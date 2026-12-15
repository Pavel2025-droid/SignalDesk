"""Opt-in validation services retain the quote-only process contract."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import continuous_analysis as ca
from test_continuous_analysis import Child


class ValidationSupervisorTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        self.root=Path(temp.name);self.folder=self.root/'analysis/session';self.folder.mkdir(parents=True)
        self.har=self.root/'demo.har';self.har.write_text('fixture only')
        self.calls=[]
        def popen(command,**kwargs):
            child=Child(100+len(self.calls));self.calls.append((command,kwargs,child));return child
        self.s=ca.Supervisor(self.har,self.folder,self.root,clock=lambda:1000.,popen=popen,
                            learning_enabled=True,validation_enabled=True,notify_telegram=True)
        self.addCleanup(self.close_logs)

    def close_logs(self):
        for item in self.s.children.values():item['stdout'].close();item['stderr'].close()

    def test_commands_opt_in_all_services_and_no_order_flags(self):
        args=ca.child_commands(self.har,self.folder,1000,learning_enabled=True,validation_enabled=True,notify_telegram=True)
        self.assertEqual(set(args),{'quotes','telegram','calendar','learning','archive','evaluation','operations',
                                   'telegram_analytics','strategies','control'})
        self.assertIn('--notify-telegram',args['operations'])
        self.assertNotIn('--notify-telegram',ca.child_commands(self.har,self.folder,1000,validation_enabled=True)['operations'])
        for command in args.values():
            for flag in ('--allow-demo-orders','--progressive','--restart-progression'):self.assertNotIn(flag,command)

    def test_start_restart_and_stop_paths_do_not_duplicate_collectors(self):
        (self.folder/'analysis.sqlite3').write_bytes(b'fixture; not opened by supervisor')
        result=self.s.tick();self.assertEqual(len(self.calls),10)
        self.s.tick();self.assertEqual(len(self.calls),10)
        self.assertTrue(result['validation_enabled']);self.assertFalse(result['trading_enabled'])
        self.s.shutdown()
        for path in ('archive_audit/stop.request','shadow/evaluation.stop.request','operations/stop.request',
                     'learning/stop.request','telegram_analytics/stop.request','strategy_lab/stop.request'):
            self.assertTrue((self.folder/path).is_file())
        self.assertTrue((self.root/'telegram/control.stop.request').is_file())

    def test_validation_config_has_strict_no_order_mode(self):
        self.assertEqual(ca.validation_config(self.root),dict(enabled=False,notify_telegram=False))
        path=self.root/'validation_config.json'
        value=dict(schema_version=1,enabled=True,mode='ANALYSIS_ONLY',notify_telegram=False)
        path.write_text(json.dumps(value));self.assertTrue(ca.validation_config(self.root)['enabled'])
        for field,bad in (('schema_version',True),('enabled','yes'),('notify_telegram',1),('mode','REAL')):
            broken=dict(value);broken[field]=bad;path.write_text(json.dumps(broken))
            with self.assertRaises(ValueError):ca.validation_config(self.root)

    def test_main_enable_creates_shadow_and_recovery_config_before_start(self):
        # A fake supervisor stops immediately: no processes, source opens or HAR parsing.
        class Fake:
            def __init__(self,*args,**kwargs):
                self.stop=self_root/'continuous.stop.request';self.options=kwargs
            def tick(self):self.stop.write_text('stop')
            def shutdown(self):pass
        self_root=self.root
        with patch.object(ca,'data_folder',return_value=self.root),patch.object(ca,'Supervisor',Fake),patch.object(ca.time,'sleep'):
            self.assertEqual(ca.main(['--har',str(self.har),'--folder',str(self.folder),'--enable-validation','--notify-telegram']),0)
        config=json.loads((self.folder/'shadow/config.json').read_text())
        self.assertEqual(config,dict(schema_version=1,mode='PAPER_ONLY',enabled=True))
        recovery=json.loads((self.root/'startup_config.json').read_text())
        self.assertEqual(recovery['mode'],'ANALYSIS_ONLY')
        self.assertEqual(recovery['folder'],str(self.folder.resolve()))
        self.assertTrue(ca.validation_config(self.root)['notify_telegram'])


if __name__=='__main__':unittest.main()

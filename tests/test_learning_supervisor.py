"""Optional learner lifecycle, without training, APIs or production data."""
import json
from pathlib import Path
import tempfile
import unittest

from signaldesk import continuous_analysis as ca
from test_continuous_analysis import Child


class LearningSupervisorTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.folder=self.root/'analysis/session'
        self.folder.mkdir(parents=True)
        self.har=self.root/'demo.har'
        self.har.write_text('fixture only')
        self.now=1000.
        self.calls=[]
        def popen(command,**kwargs):
            child=Child(100+len(self.calls))
            self.calls.append((command,kwargs,child))
            return child
        self.supervisor=ca.Supervisor(self.har,self.folder,self.root,popen=popen,
                                     clock=lambda:self.now,learning_enabled=True)
        self.addCleanup(self.close_logs)

    def close_logs(self):
        for child in self.supervisor.children.values():
            child['stdout'].close()
            child['stderr'].close()

    def test_explicit_shadow_command_is_bounded_and_no_order_switch(self):
        commands=ca.child_commands(self.har,self.folder,self.now,learning_enabled=True)
        self.assertEqual(set(commands),{'quotes','telegram','calendar','learning'})
        command=commands['learning']
        self.assertEqual(command[command.index('-m')+1],'signaldesk.learning_worker')
        self.assertEqual(command[command.index('--folder')+1],str(self.folder))
        self.assertEqual(float(command[-1]),self.now+43200)
        self.assertEqual(command[command.index('--batch-size')+1],'512')
        self.assertNotIn('--allow-demo-orders',command)
        self.assertNotIn('--progressive',command)

    def test_learning_waits_for_source_and_is_not_duplicated(self):
        first=self.supervisor.tick()
        self.assertEqual(first['services']['learning']['state'],'waiting_for_source')
        (self.folder/'analysis.sqlite3').write_bytes(b'fixture: supervisor never opens it')
        self.now+=2
        self.supervisor.tick()
        self.assertEqual(len(self.calls),4)
        self.now+=10
        current=self.supervisor.tick()
        self.assertEqual(len(self.calls),4)
        self.assertEqual(current['services']['learning']['state'],'running')
        self.assertTrue(current['learning_enabled'])
        self.assertEqual(current['learning_mode'],'SHADOW_ONLY')
        self.assertFalse(current['trading_enabled'])

    def test_stop_and_failure_are_independent_from_quote_collector(self):
        (self.folder/'analysis.sqlite3').write_bytes(b'fixture')
        self.supervisor.tick()
        worker=self.supervisor.children['learning']
        worker['process'].returncode=1
        stop=self.folder/'learning/stop.request'
        stop.parent.mkdir()
        stop.write_text('stop')
        self.now+=1
        result=self.supervisor.tick()
        self.assertEqual(result['services']['learning']['state'],'paused_by_stop_request')
        self.assertEqual(result['services']['quotes']['state'],'running')
        stop.unlink()
        self.now+=60
        self.supervisor.tick()
        self.assertEqual(len(self.calls),5)
        self.assertEqual(self.calls[-1][0][self.calls[-1][0].index('-m')+1],'signaldesk.learning_worker')

    def test_shutdown_places_learner_stop_in_its_own_folder(self):
        (self.folder/'analysis.sqlite3').write_bytes(b'fixture')
        self.supervisor.tick()
        self.supervisor.shutdown()
        self.assertTrue((self.folder/'learning/stop.request').exists())
        self.assertTrue((self.folder/'stop.request').exists())
        self.assertTrue((self.root/'calendar/stop.request').exists())
        self.assertTrue((self.root/'telegram/stop.request').exists())
        self.assertFalse((self.root/'learning/stop.request').exists())

    def test_saved_config_is_explicit_shadow_and_strictly_typed(self):
        self.assertFalse(ca.learning_config(self.root))
        path=self.root/'learning_config.json'
        for enabled in (True,False):
            path.write_text(json.dumps(dict(schema_version=1,enabled=enabled,mode='SHADOW_ONLY')))
            self.assertIs(ca.learning_config(self.root),enabled)
        for invalid in ({},dict(schema_version=1,enabled='true',mode='SHADOW_ONLY'),
                        dict(schema_version=1,enabled=True,mode='LIVE'),
                        dict(schema_version=True,enabled=True,mode='SHADOW_ONLY'),[],'enabled'):
            path.write_text(json.dumps(invalid))
            with self.assertRaises(ValueError):ca.learning_config(self.root)
        for value in (1,'yes',None):
            with self.assertRaises(ValueError):ca.Supervisor(self.har,self.folder,self.root,learning_enabled=value)


if __name__=='__main__':unittest.main()

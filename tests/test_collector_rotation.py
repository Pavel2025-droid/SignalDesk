"""Offline process fakes verify reporting cannot hold up collector renewal."""
from datetime import datetime,timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import Mock,patch

from signaldesk import continuous_analysis as continuous,night
from signaldesk.final_report_worker import REQUEST,STATUS,STOP


class Child:
    def __init__(self,pid):self.pid=pid;self.returncode=None;self.wait_calls=[]
    def poll(self):return self.returncode
    def wait(self,timeout):self.wait_calls.append(timeout);self.returncode=0;return 0


class CollectorRotationTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name);self.folder=self.root/'source';self.folder.mkdir()
        self.har=self.root/'unused.har';self.har.write_text('fixture, not read')
        (self.folder/'analysis.sqlite3').write_bytes(b'not opened by supervisor')
        self.now=1000.;self.calls=[]
        def popen(command,**kwargs):
            child=Child(100+len(self.calls));self.calls.append((command,kwargs,child));return child
        self.supervisor=continuous.Supervisor(self.har,self.folder,self.root,
            popen=popen,clock=lambda:self.now)
        self.addCleanup(self.close_logs)

    def close_logs(self):
        states=list(self.supervisor.children.values())
        if self.supervisor.report_child:states.append(self.supervisor.report_child)
        for state in states:
            state['stdout'].close();state['stderr'].close()

    def request(self,key='finished-runtime'):
        (self.folder/REQUEST).write_text(json.dumps(dict(request_key=key,collector_pid=999,
            requested_at=self.now,status=dict(runtime_id=key,max_orders=0,quotes_enabled=True,state='finished',
                pid=999,mode='DEMO ONLY',at_utc=datetime.fromtimestamp(self.now,timezone.utc).isoformat()))))

    def test_commands_defer_only_quote_report_and_keep_order_guard(self):
        commands=continuous.child_commands(self.har,self.folder,self.now)
        self.assertIn('--defer-final-report',commands['quotes'])
        self.assertEqual(commands['quotes'][commands['quotes'].index('--max-trades')+1],'0')
        self.assertNotIn('--defer-final-report',commands['telegram'])
        self.assertNotIn('--allow-demo-orders',commands['quotes'])

    def test_finished_but_alive_is_finalizing_and_never_duplicated(self):
        self.supervisor.tick();old=self.supervisor.children['quotes']['process']
        self.now+=1;self.request()
        (self.folder/'status.json').write_text(json.dumps(dict(state='finished',
            at_utc=datetime.fromtimestamp(self.now,timezone.utc).isoformat(),runtime_id='finished-runtime')))
        state=self.supervisor.tick()
        self.assertEqual(state['services']['quotes']['state'],'finalizing')
        self.assertEqual(state['reporting']['state'],'waiting_for_collector_exit')
        self.assertEqual(len(self.calls),3)
        old.returncode=0;self.now+=1
        state=self.supervisor.tick()
        self.assertEqual(state['services']['quotes']['state'],'starting')
        self.assertEqual(state['reporting']['state'],'starting')
        self.assertEqual(len(self.calls),5)
        self.assertIn('signaldesk.night',self.calls[3][0])
        self.assertIn('signaldesk.final_report_worker',self.calls[4][0])
        self.assertNotIn('--har',self.calls[4][0])

    def test_live_report_cannot_block_a_later_collector_rotation(self):
        self.request();self.supervisor.tick()
        report=self.supervisor.report_child['process']
        self.supervisor.children['quotes']['process'].returncode=0;self.now+=43200
        state=self.supervisor.tick()
        self.assertEqual(state['services']['quotes']['state'],'starting')
        self.assertEqual(state['reporting']['state'],'running')
        self.assertIs(self.supervisor.report_child['process'],report)
        self.assertEqual(len(self.calls),5)

    def test_report_crash_is_not_retried_on_each_tick_or_supervisor_restart(self):
        self.request();self.supervisor.tick()
        self.supervisor.report_child['process'].returncode=2;self.now+=1
        self.assertEqual(self.supervisor.tick()['reporting']['state'],'failed')
        self.now+=2;self.supervisor.tick()
        self.assertEqual(len(self.calls),4)
        saved=json.loads((self.folder/STATUS).read_text())
        self.assertEqual(saved['error_code'],'REPORT_EXIT_WITHOUT_RESULT')
        self.assertEqual(self.supervisor._tick_report(self.now)['state'],'failed')

    def test_auth_failure_does_not_restart_quotes_when_report_is_queued(self):
        self.supervisor.tick();quote=self.supervisor.children['quotes']['process']
        self.now+=1
        (self.folder/'status.json').write_text(json.dumps(dict(state='auth_required',
            at_utc=datetime.fromtimestamp(self.now,timezone.utc).isoformat())))
        self.supervisor.tick();quote.returncode=0;self.request();self.now+=1
        state=self.supervisor.tick()
        self.assertEqual(state['services']['quotes']['state'],'auth_required')
        self.assertEqual(sum('signaldesk.night' in row[0] for row in self.calls),1)

    def test_shutdown_uses_separate_report_stop_and_waits_without_terminate(self):
        self.request();self.supervisor.tick();child=self.supervisor.report_child['process']
        self.supervisor.shutdown()
        self.assertTrue((self.folder/STOP).exists())
        self.assertTrue((self.folder/'stop.request').exists())
        self.assertEqual(len(child.wait_calls),1)

    def test_persisted_claim_prevents_heavy_retry_after_lost_supervisor_ownership(self):
        self.request()
        (self.folder/STATUS).write_text(json.dumps(dict(request_key='finished-runtime',state='claimed')))
        state=self.supervisor.tick()
        self.assertEqual(state['reporting']['state'],'pending_unverified')
        self.assertIsNone(self.supervisor.report_child)
        self.assertEqual(len(self.calls),3)

    def test_report_spawn_failure_is_terminal_but_new_segment_can_queue_another(self):
        self.supervisor.tick();self.request()
        original=self.supervisor.popen
        self.supervisor.popen=Mock(side_effect=OSError('PRIVATE_START_FAILURE'))
        self.assertEqual(self.supervisor.tick()['reporting']['state'],'failed')
        self.supervisor.tick();self.supervisor.popen.assert_called_once()
        self.supervisor.popen=original;self.request('next-runtime')
        self.assertEqual(self.supervisor.tick()['reporting']['state'],'starting')
        self.assertEqual(self.supervisor.report_child['request_key'],'next-runtime')

    def test_adoption_retains_report_and_collectors_without_starting_duplicates(self):
        self.request();self.supervisor.tick()
        identities={child.pid:dict(pid=child.pid,created_ts=self.now,
            executable=command[0],command_line=json.dumps(command)) for command,kwargs,child in self.calls}
        original={child.pid:child for command,kwargs,child in self.calls}
        starter=Mock(side_effect=AssertionError('adoption must not spawn'))
        with patch.object(continuous,'windows_argv',side_effect=json.loads):
            replacement=continuous.Supervisor(self.har,self.folder,self.root,popen=starter,
                clock=lambda:self.now,adopt_current=True,inspector=lambda pid:identities[pid],
                adopter=lambda pid,created:original[pid])
        try:
            result=replacement.tick()
            self.assertEqual(result['reporting']['state'],'running')
            self.assertEqual(result['reporting']['pid'],self.supervisor.report_child['process'].pid)
            starter.assert_not_called()
        finally:
            for state in list(replacement.children.values())+[replacement.report_child]:
                state['stdout'].close();state['stderr'].close()


class CollectorFinalizationTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        self.folder=Path(temporary.name)

    def session(self,**kwargs):
        session=night.NightSession('unused',self.folder,time.time()+3600,**kwargs)
        session.session=Mock()  # No HAR, socket or server is ever accessed.
        return session

    def test_deferred_collector_closes_database_without_building_report(self):
        session=self.session(max_trades=0,defer_final_report=True)
        with patch.object(night,'write_report',side_effect=AssertionError('heavy report on collector path')):
            session.run()
        with self.assertRaises(sqlite3.ProgrammingError):session.research.db.execute('SELECT 1')
        request=json.loads((self.folder/REQUEST).read_text())
        self.assertEqual(request['request_key'],session.runtime_id)
        self.assertEqual(request['status']['state'],'finished')
        self.assertEqual(request['status']['final_report_mode'],'deferred')

    def test_standalone_night_keeps_inline_report_and_closes_even_on_report_error(self):
        session=self.session()
        with patch.object(night,'write_report',side_effect=RuntimeError('report fixture')) as report:
            with self.assertRaises(RuntimeError):session.run()
        report.assert_called_once()
        with self.assertRaises(sqlite3.ProgrammingError):session.research.db.execute('SELECT 1')
        self.assertFalse((self.folder/REQUEST).exists())

    def test_defer_cannot_enable_orders_or_external_execution(self):
        for options in (dict(allow_demo_orders=True,max_trades=0),dict(max_trades=1),
                        dict(max_trades=0,execution_source=self.folder/'unopened.sqlite3')):
            with self.subTest(options=options),self.assertRaises(ValueError):
                self.session(defer_final_report=True,**options)


if __name__=='__main__':unittest.main()

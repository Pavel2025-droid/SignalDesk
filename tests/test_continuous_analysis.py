"""Offline supervisor lifecycle: fake children, temporary paths, no GUI or broker."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
from datetime import datetime,timezone
import tempfile
import unittest
from unittest.mock import Mock,patch

from signaldesk import continuous_analysis as continuous


class Child:
    def __init__(self,pid):
        self.pid=pid
        self.returncode=None
        self.wait_calls=[]

    def poll(self):
        return self.returncode

    def wait(self,timeout):
        self.wait_calls.append(timeout)
        self.returncode=0
        return 0


class ContinuousAnalysisTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.folder=self.root/'analysis'/'session';self.folder.mkdir(parents=True)
        self.har=self.root/'demo.har';self.har.write_text('test fixture, never parsed',encoding='ascii')
        self.clock=[1000.0]
        self.calls=[]

        def popen(command,**kwargs):
            process=Child(100+len(self.calls))
            self.calls.append((command,kwargs,process))
            return process

        self.supervisor=continuous.Supervisor(self.har,self.folder,self.root,
            popen=popen,clock=lambda:self.clock[0])
        self.addCleanup(self.close_logs)

    def close_logs(self):
        for child in self.supervisor.children.values():
            for stream in ('stdout','stderr'):
                child[stream].close()

    def source_exists(self):
        # The supervisor must not open/initialize this deliberately invalid DB.
        (self.folder/'analysis.sqlite3').write_bytes(b'not an SQLite database')

    def test_commands_are_bounded_quote_only_and_have_no_shell_or_order_switch(self):
        commands=continuous.child_commands(self.har,self.folder,self.clock[0],python='test-python')
        self.assertEqual(set(commands),{'quotes','telegram','calendar'})
        for command in commands.values():
            self.assertIsInstance(command,list)
            self.assertEqual(command[0],'test-python')
            self.assertNotIn('--allow-demo-orders',command)
            self.assertNotIn('--progressive',command)
            self.assertNotIn('--restart-progression',command)
        quotes=commands['quotes']
        self.assertEqual(quotes[quotes.index('--max-trades')+1],'0')
        self.assertEqual(quotes[quotes.index('--min-payout')+1],'92')
        self.assertEqual(float(quotes[quotes.index('--deadline')+1]),self.clock[0]+43200)
        self.assertEqual(commands['telegram'][-2:],['--duration','43200'])

    def test_segment_bounds_reject_unbounded_or_mistyped_durations(self):
        for segment in (0,59,43201,-60,60.0,True):
            with self.subTest(segment=segment),self.assertRaises(ValueError):
                continuous.child_commands(self.har,self.folder,self.clock[0],segment_seconds=segment)

    def test_startup_without_database_is_nonblocking_and_only_starts_quotes(self):
        with patch('signaldesk.continuous_analysis.time.sleep',side_effect=AssertionError('tick must not sleep')):
            report=self.supervisor.tick()
        self.assertEqual(len(self.calls),1)
        self.assertEqual(report['services']['quotes']['state'],'starting')
        self.assertEqual(report['services']['telegram']['state'],'waiting_for_source')
        self.assertEqual(report['services']['calendar']['state'],'waiting_for_source')
        self.assertFalse((self.folder/'analysis.sqlite3').exists())
        kwargs=self.calls[0][1]
        self.assertEqual(kwargs['stdin'],subprocess.DEVNULL)
        self.assertEqual(kwargs['creationflags'],getattr(subprocess,'CREATE_NO_WINDOW',0))
        self.assertNotIn('shell',kwargs)
        self.assertIs(report['trading_enabled'],False)
        persisted=json.loads((self.root/'continuous_status.json').read_text(encoding='utf-8'))
        self.assertEqual(persisted['mode'],'CONTINUOUS_ANALYSIS_ONLY')

    def test_running_children_are_not_duplicated_and_database_is_not_opened(self):
        self.source_exists()
        self.supervisor.tick()
        self.assertEqual(len(self.calls),3)
        self.clock[0]+=10
        report=self.supervisor.tick()
        self.assertEqual(len(self.calls),3)
        self.assertTrue(all(state['state']=='running' for state in report['services'].values()))
        self.assertEqual((self.folder/'analysis.sqlite3').read_bytes(),b'not an SQLite database')

    def test_failed_child_retries_after_backoff_while_other_children_keep_running(self):
        self.source_exists();self.supervisor.tick()
        first=self.supervisor.children['quotes']
        first['process'].returncode=1
        self.clock[0]+=1
        report=self.supervisor.tick()
        retry=report['services']['quotes']['retry_at']
        self.assertEqual(report['services']['quotes']['state'],'retry_wait')
        self.assertGreater(retry,self.clock[0])
        self.assertTrue(first['stdout'].closed)
        self.assertTrue(first['stderr'].closed)
        self.clock[0]=retry-0.1;self.supervisor.tick()
        self.assertEqual(len(self.calls),3)
        self.clock[0]=retry;self.supervisor.tick()
        self.assertEqual(len(self.calls),4)
        replacement=self.supervisor.children['quotes']
        self.assertNotEqual(replacement['process'].pid,first['process'].pid)
        replacement['process'].returncode=1
        self.clock[0]+=1
        second=self.supervisor.tick()['services']['quotes']
        self.assertGreater(second['retry_at']-self.clock[0],retry-1001)

    def test_finished_segments_renew_with_future_deadline_and_same_source(self):
        self.source_exists();self.supervisor.tick()
        old_deadline=float(self.calls[0][0][self.calls[0][0].index('--deadline')+1])
        for state in self.supervisor.children.values():state['process'].returncode=0
        self.clock[0]=old_deadline
        self.supervisor.tick()
        # A successful bounded segment renews immediately, without error backoff.
        self.assertEqual(len(self.calls),6)
        renewal_time=self.clock[0]
        self.clock[0]+=301
        self.supervisor.tick()
        self.assertEqual(len(self.calls),6)
        renewed=self.calls[3][0]
        self.assertEqual(renewed[renewed.index('--folder')+1],str(self.folder.resolve()))
        self.assertEqual(float(renewed[renewed.index('--deadline')+1]),renewal_time+43200)
        self.assertEqual(renewed[renewed.index('--max-trades')+1],'0')

    def test_service_stop_requests_pause_launch_and_removal_resumes_only_that_service(self):
        self.source_exists()
        flags=[self.folder/'stop.request',self.root/'telegram'/'stop.request',self.root/'calendar'/'stop.request']
        for flag in flags:
            flag.parent.mkdir(parents=True,exist_ok=True);flag.write_text('stop\n',encoding='ascii')
        report=self.supervisor.tick()
        self.assertEqual(len(self.calls),0)
        self.assertTrue(all(state['state']=='paused_by_stop_request' for state in report['services'].values()))
        flags[0].unlink()
        report=self.supervisor.tick()
        self.assertEqual(len(self.calls),1)
        self.assertEqual(report['services']['quotes']['state'],'starting')
        self.assertEqual(report['services']['telegram']['state'],'paused_by_stop_request')

    def test_shutdown_requests_graceful_stop_for_each_child_without_force_kill(self):
        self.source_exists();self.supervisor.tick()
        self.supervisor.shutdown()
        for folder in (self.folder,self.root/'telegram',self.root/'calendar'):
            self.assertEqual((folder/'stop.request').read_text(encoding='ascii'),'stop\n')
        for state in self.supervisor.children.values():
            self.assertEqual(len(state['process'].wait_calls),1)
            self.assertGreater(state['process'].wait_calls[0],0)
            self.assertLessEqual(state['process'].wait_calls[0],20)
            self.assertTrue(state['stdout'].closed)
            self.assertTrue(state['stderr'].closed)

    def test_stop_command_only_writes_global_request_without_launching_children(self):
        with patch('signaldesk.continuous_analysis.data_folder',return_value=self.root), \
             patch('signaldesk.continuous_analysis.Supervisor') as constructor:
            self.assertEqual(continuous.main(['--stop']),0)
        constructor.assert_not_called()
        self.assertTrue((self.root/'continuous.stop.request').exists())

    def test_main_obeys_global_stop_and_releases_supervisor_and_lock(self):
        lock=Mock();lock.acquire.return_value=True
        supervisor=Mock();supervisor.stop=self.root/'continuous.stop.request'
        supervisor.tick.side_effect=lambda:supervisor.stop.write_text('stop\n',encoding='ascii')
        with patch('signaldesk.continuous_analysis.data_folder',return_value=self.root), \
             patch('signaldesk.continuous_analysis.InstanceLock',return_value=lock), \
             patch('signaldesk.continuous_analysis.Supervisor',return_value=supervisor), \
             patch('signaldesk.continuous_analysis.time.sleep') as sleeper,redirect_stdout(io.StringIO()):
            self.assertEqual(continuous.main(['--har',str(self.har),'--folder',str(self.folder)]),0)
        supervisor.tick.assert_called_once();supervisor.shutdown.assert_called_once();lock.close.assert_called_once()
        sleeper.assert_called_once_with(2)
        pointer=json.loads((self.root/'active_analysis_session.json').read_text(encoding='utf-8'))
        self.assertIs(pointer['trading_enabled'],False)
        self.assertEqual(pointer['max_trades'],0)
        self.assertIs(pointer['continuous'],True)

    def test_process_start_failure_obeys_backoff_even_after_supervisor_adoption(self):
        failed=Mock(side_effect=OSError('PRIVATE_PROCESS_ERROR'))
        self.supervisor.popen=failed
        first=self.supervisor.tick()
        self.assertEqual(first['services']['quotes']['state'],'start_failed')
        retry=first['services']['quotes']['retry_at']
        self.assertGreater(retry,self.clock[0])
        self.supervisor.tick()
        failed.assert_called_once()
        replacement_popen=Mock()
        adopted=continuous.Supervisor(self.har,self.folder,self.root,clock=lambda:self.clock[0],
            popen=replacement_popen,adopt_current=True,inspector=Mock(),adopter=Mock())
        adopted.tick()
        replacement_popen.assert_not_called()
        self.clock[0]=retry
        second=self.supervisor.tick()['services']['quotes']
        self.assertEqual(failed.call_count,2)
        self.assertGreater(second['retry_at']-retry,retry-1000)
        self.assertNotIn('PRIVATE_PROCESS_ERROR',json.dumps(first))

    def test_auth_failure_waits_for_har_change_without_replaying_old_credentials(self):
        self.supervisor.tick()
        first=self.supervisor.children['quotes']['process']
        self.clock[0]+=1
        (self.folder/'status.json').write_text(json.dumps({'state':'auth_required',
            'at_utc':datetime.fromtimestamp(self.clock[0],timezone.utc).isoformat()}),encoding='utf-8')
        # Surface authentication even during the child's last report save.
        self.assertEqual(self.supervisor.tick()['services']['quotes']['state'],'auth_required')
        first.returncode=0
        self.clock[0]+=3600
        self.assertEqual(self.supervisor.tick()['services']['quotes']['state'],'auth_required')
        self.assertEqual(len(self.calls),1)
        self.har.write_text('updated test HAR fixture',encoding='ascii')
        self.clock[0]+=1
        self.assertEqual(self.supervisor.tick()['services']['quotes']['state'],'starting')
        self.assertEqual(len(self.calls),2)
        (self.folder/'status.json').write_text(json.dumps({'state':'collecting','demo_balance_verified':True,
            'at_utc':datetime.fromtimestamp(self.clock[0],timezone.utc).isoformat()}),encoding='utf-8')
        self.assertEqual(self.supervisor.tick()['services']['quotes']['state'],'running')

    def test_old_auth_status_cannot_block_new_successful_process(self):
        (self.folder/'status.json').write_text(json.dumps({'state':'auth_required',
            'at_utc':datetime.fromtimestamp(self.clock[0]-1,timezone.utc).isoformat()}),encoding='utf-8')
        self.supervisor.tick()
        self.assertEqual(self.supervisor.tick()['services']['quotes']['state'],'running')

    def identities(self):
        return {process.pid:dict(pid=process.pid,created_ts=self.clock[0],
            executable=str(Path(sys.executable).resolve()),command_line=json.dumps(command))
            for command,kwargs,process in self.calls}

    def test_adoption_verifies_existing_children_without_restarting_quotes(self):
        self.source_exists();self.supervisor.tick()
        identities=self.identities()
        original={state['process'].pid:state['process'] for state in self.supervisor.children.values()}
        starter=Mock(side_effect=AssertionError('adopted children must not restart'))
        inspector=Mock(side_effect=lambda pid:identities[pid])
        adopter=Mock(side_effect=lambda pid,created:original[pid])
        with patch('signaldesk.continuous_analysis.windows_argv',side_effect=json.loads):
            replacement=continuous.Supervisor(self.har,self.folder,self.root,popen=starter,
                clock=lambda:self.clock[0],adopt_current=True,inspector=inspector,adopter=adopter)
        report=replacement.tick()
        starter.assert_not_called()
        self.assertEqual(inspector.call_count,3)
        self.assertEqual(adopter.call_count,3)
        self.assertEqual(set(replacement.children),{'quotes','telegram','calendar'})
        for state in replacement.children.values():
            self.assertTrue(state['adopted']);state['stdout'].close();state['stderr'].close()
        self.assertTrue(all(value['state']=='running' for value in report['services'].values()))
        self.assertEqual(replacement.children['quotes']['process'].pid,self.supervisor.children['quotes']['process'].pid)

    def test_unverified_adoption_never_launches_replacement_above_unknown_pid(self):
        self.source_exists();self.supervisor.tick()
        identities=self.identities()
        quote_pid=self.supervisor.children['quotes']['process'].pid
        original={state['process'].pid:state['process'] for state in self.supervisor.children.values()}
        args=json.loads(identities[quote_pid]['command_line'])
        args[args.index('--max-trades')+1]='100'
        identities[quote_pid]['command_line']=json.dumps(args)
        starter=Mock(side_effect=AssertionError('unverified collector must not be replaced'))
        with patch('signaldesk.continuous_analysis.windows_argv',side_effect=json.loads):
            replacement=continuous.Supervisor(self.har,self.folder,self.root,popen=starter,clock=lambda:self.clock[0],
                adopt_current=True,inspector=lambda pid:identities[pid],adopter=lambda pid,created:original[pid])
        report=replacement.tick()
        self.assertEqual(report['services']['quotes']['state'],'adoption_unverified')
        self.assertNotIn('quotes',replacement.children)
        starter.assert_not_called()
        for state in replacement.children.values():state['stdout'].close();state['stderr'].close()

    def test_identity_requires_matching_source_module_executable_and_creation_time(self):
        command=continuous.child_commands(self.har,self.folder,self.clock[0])['quotes']
        valid=dict(pid=100,created_ts=self.clock[0],executable=str(Path(sys.executable).resolve()),command_line=json.dumps(command))
        mutations=[]
        for option,value in (('--folder',str(self.root/'unrelated')),('-m','signaldesk.other'),('--max-trades','100')):
            args=list(command);args[args.index(option)+1]=value
            mutations.append(dict(valid,command_line=json.dumps(args)))
        mutations += [dict(valid,command_line=json.dumps(command+['--allow-demo-orders'])),
                      dict(valid,created_ts=self.clock[0]+60),dict(valid,executable=str(self.root/'other.exe'))]
        with patch('signaldesk.continuous_analysis.windows_argv',side_effect=json.loads):
            self.assertTrue(continuous.identity_matches(valid,'quotes',self.clock[0],self.har,self.folder,sys.executable))
            for info in mutations:
                with self.subTest(info=info):
                    self.assertFalse(continuous.identity_matches(info,'quotes',self.clock[0],self.har,self.folder,sys.executable))

    def test_adoption_rejects_another_source_before_inspecting_or_launching_processes(self):
        self.source_exists();self.supervisor.tick()
        pointer=self.root/'continuous_status.json'
        saved=json.loads(pointer.read_text());saved['source_folder']=str(self.root/'another-source')
        pointer.write_text(json.dumps(saved),encoding='utf-8')
        inspector,starter=Mock(),Mock()
        with self.assertRaises(ValueError):
            continuous.Supervisor(self.har,self.folder,self.root,popen=starter,
                clock=lambda:self.clock[0],adopt_current=True,inspector=inspector)
        inspector.assert_not_called();starter.assert_not_called()

    def test_absent_recorded_pid_is_renewed_instead_of_blocking_adoption_forever(self):
        self.source_exists();self.supervisor.tick()
        identities=self.identities()
        quote_pid=self.supervisor.children['quotes']['process'].pid
        original={state['process'].pid:state['process'] for state in self.supervisor.children.values()}

        def inspect(pid):
            if pid==quote_pid:
                raise ProcessLookupError('recorded child has exited')
            return identities[pid]

        starter=Mock(return_value=Child(999))
        with patch('signaldesk.continuous_analysis.windows_argv',side_effect=json.loads):
            replacement=continuous.Supervisor(self.har,self.folder,self.root,popen=starter,
                clock=lambda:self.clock[0],adopt_current=True,inspector=inspect,
                adopter=lambda pid,created:original[pid])
        try:
            report=replacement.tick()
            self.assertEqual(report['services']['quotes']['state'],'starting')
            self.assertEqual(report['services']['quotes']['pid'],999)
            self.assertEqual(starter.call_count,1)
            self.assertEqual(report['services']['telegram']['state'],'running')
            self.assertEqual(report['services']['calendar']['state'],'running')
        finally:
            for state in replacement.children.values():
                state['stdout'].close();state['stderr'].close()

    def test_invalid_adoption_preserves_active_pointer_and_stop_requests(self):
        (self.root/'continuous_status.json').write_bytes(b'\0'*803)
        active=self.root/'active_analysis_session.json'
        active.write_text('{"existing": true}',encoding='utf-8')
        stop=self.root/'continuous.stop.request';stop.write_text('stop\n',encoding='ascii')
        lock=Mock();lock.acquire.return_value=True
        with patch('signaldesk.continuous_analysis.data_folder',return_value=self.root), \
             patch('signaldesk.continuous_analysis.InstanceLock',return_value=lock), \
             patch('signaldesk.continuous_analysis.subprocess.Popen') as starter, \
             self.assertRaisesRegex(ValueError,'No matching continuous analysis state'):
            continuous.main(['--har',str(self.har),'--folder',str(self.folder),'--adopt-current'])
        self.assertEqual(json.loads(active.read_text()),{'existing':True})
        self.assertEqual(stop.read_text(),'stop\n')
        starter.assert_not_called();lock.close.assert_called_once()

    def test_normal_start_recovers_corrupted_status_without_reading_or_adopting_it(self):
        (self.root/'continuous_status.json').write_bytes(b'\0'*803)
        self.assertEqual(self.supervisor.tick()['services']['quotes']['state'],'starting')
        recovered=json.loads((self.root/'continuous_status.json').read_text(encoding='utf-8'))
        self.assertEqual(recovered['mode'],'CONTINUOUS_ANALYSIS_ONLY')
        self.assertIs(recovered['trading_enabled'],False)
        self.assertEqual(len(self.calls),1)

    def test_malformed_adoption_structure_is_rejected_without_inspecting_processes(self):
        self.supervisor.tick()
        path=self.root/'continuous_status.json'
        good=json.loads(path.read_text(encoding='utf-8'))
        malformed=[[],dict(good,services=[]),dict(good,services={'quotes':[]})]
        inspector,starter=Mock(),Mock()
        for saved in malformed:
            with self.subTest(saved=saved):
                path.write_text(json.dumps(saved),encoding='utf-8')
                with self.assertRaisesRegex(ValueError,'No matching continuous analysis state'):
                    continuous.Supervisor(self.har,self.folder,self.root,popen=starter,
                        clock=lambda:self.clock[0],adopt_current=True,inspector=inspector)
        inspector.assert_not_called();starter.assert_not_called()


if __name__=='__main__':unittest.main()

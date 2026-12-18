"""Local health, alert deduplication and recovery command safety."""
from datetime import datetime,timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from signaldesk import operations,startup
from signaldesk.instance import InstanceLock


class OperationsTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name);self.folder=self.root/'analysis/session';self.folder.mkdir(parents=True)
        self.now=2000.
        self.paths={'quotes':self.folder/'status.json','telegram':self.root/'telegram/poll_status.json',
            'calendar':self.root/'calendar/status.json','learning':self.folder/'learning/status.json',
            'archive':self.folder/'archive_audit/status.json','evaluation':self.folder/'shadow/evaluation_status.json',
            'capture':self.folder/'shadow/capture_status.json',
            'telegram_analytics':self.folder/'telegram_analytics/status.json',
            'strategies':self.folder/'strategy_lab/status.json',
            'control':self.root/'telegram/control_status.json'}
        self.healthy()

    def write(self,name,data):
        p=self.paths[name];p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(data),encoding='utf-8')

    def healthy(self,now=None):
        stamp=datetime.fromtimestamp(now or self.now,timezone.utc).isoformat()
        for name in self.paths:self.write(name,dict(at_utc=stamp,state='ready'))

    def test_snapshot_marks_stale_missing_clock_skew_and_complete_archive(self):
        self.assertEqual(operations.snapshot(self.folder,self.root,self.now)['state'],'ok')
        self.write('quotes',dict(state='collecting',at_utc='1970-01-01T00:00:00+00:00'))
        self.paths['telegram'].unlink()
        self.write('calendar',dict(state='collecting',at_utc=datetime.fromtimestamp(self.now+60,timezone.utc).isoformat()))
        self.write('archive',dict(state='complete',at_utc='1970-01-01T00:00:00+00:00'))
        s=operations.snapshot(self.folder,self.root,self.now)
        self.assertEqual({i['service'] for i in s['issues']},{'quotes','telegram','calendar'})
        self.assertTrue(s['services']['archive']['healthy'])

    def test_corrupt_and_oversized_status_do_not_crash(self):
        self.paths['quotes'].write_text('{corrupt')
        self.paths['telegram'].write_bytes(b'x'*(operations.MAX_JSON+1))
        s=operations.snapshot(self.folder,self.root,self.now)
        self.assertFalse(s['services']['quotes']['healthy'])
        self.assertEqual(s['services']['telegram']['details']['error_code'],'STATUS_TOO_LARGE')

    def test_expired_demo_intent_is_published_as_inactive_without_rewriting_it(self):
        execution=self.root/'analysis/executor';execution.mkdir()
        pointer=self.root/'active_demo_session.json'
        pointer.write_text(json.dumps(dict(mode='GUARDED_DEMO_AUTOTRADE',trading_enabled=True,
            folder=str(execution.resolve()),execution_source=str(self.folder.resolve()),
            resumed_at=datetime.fromtimestamp(1000,timezone.utc).isoformat(),deadline_utc=1900,
            max_trades=100,executor_pid=1234)),encoding='utf-8')
        before=pointer.read_bytes()
        result=operations.monitor_cycle(self.folder,self.root,now=self.now)
        self.assertEqual(result['demo_execution']['state'],'expired')
        self.assertFalse(result['demo_execution']['active'])
        self.assertIn('DEMO_EXECUTION_NOT_ACTIVE',{row['code'] for row in result['issues']})
        published=json.loads((self.folder/'operations/status.json').read_text(encoding='utf-8-sig'))
        self.assertFalse(published['demo_execution']['active'])
        self.assertEqual(before,pointer.read_bytes())

    def test_health_record_keeps_large_analytics_in_separate_metric_files(self):
        metrics=self.folder/'telegram_analytics/metrics.json'
        metrics.write_text(json.dumps(dict(windows={},pair_hours=['x'*1000]*1500)))
        operations.monitor_cycle(self.folder,self.root,now=self.now)
        status=self.folder/'operations/status.json'
        value=json.loads(status.read_text(encoding='utf-8-sig'))
        self.assertLess(status.stat().st_size,50000)
        self.assertNotIn('telegram_evaluation',value)
        self.assertIn('telegram_analytics/metrics.json',value['metric_files'])

    def test_delivered_autopause_and_historical_replay_have_distinct_reasons(self):
        stamp=datetime.fromtimestamp(self.now,timezone.utc).isoformat()
        self.write('telegram_analytics',dict(state='ready',at_utc=stamp,paused_scopes=1))
        self.write('learning',dict(state='collecting',at_utc=stamp,
            prospective_replay=[dict(model_id='fixture',selected_n=100,selected_unit_ev=-.1)]))
        result=operations.snapshot(self.folder,self.root,self.now)
        reasons={i['code']:i['reason'] for i in result['issues']}
        self.assertEqual(reasons['DELIVERED_SIGNALS_AUTO_PAUSED'],'DELIVERED_AUTO_PAUSE_ACTIVE')
        self.assertEqual(reasons['SHADOW_NEGATIVE_RESULT'],'NEGATIVE_POST_REGISTRATION_REPLAY_NOT_DELIVERED')

    def test_negative_shadow_model_is_flagged_with_sufficient_count(self):
        self.write('learning',dict(state='collecting',at_utc=datetime.fromtimestamp(self.now,timezone.utc).isoformat(),
            prospective_replay=[dict(model_id='fixture',selected_n=100,selected_unit_ev=-.1)]))
        s=operations.snapshot(self.folder,self.root,self.now)
        self.assertEqual(s['issues'][0]['code'],'SHADOW_NEGATIVE_RESULT')
        self.assertFalse(s['trading_enabled'])

    def test_warmup_and_ambiguous_alert_are_not_repeated(self):
        self.write('quotes',dict(state='auth_required',at_utc=datetime.fromtimestamp(self.now,timezone.utc).isoformat()))
        sender=Mock(side_effect=RuntimeError('must never enter status'))
        operations.monitor_cycle(self.folder,self.root,now=self.now,notify=True,sender=sender)
        sender.assert_not_called()
        self.healthy(self.now+130)
        self.write('quotes',dict(state='auth_required',at_utc=datetime.fromtimestamp(self.now+130,timezone.utc).isoformat()))
        s=operations.monitor_cycle(self.folder,self.root,now=self.now+130,notify=True,sender=sender)
        self.assertEqual(sender.call_count,1)
        self.assertEqual(s['recent_events'][-1]['delivery'],'UNKNOWN')
        operations.monitor_cycle(self.folder,self.root,now=self.now+140,notify=True,sender=sender)
        self.assertEqual(sender.call_count,1)
        self.assertNotIn('must never enter status',(self.folder/'operations/status.json').read_text())

    def test_alert_recovery_flap_is_cooled_down_and_no_network_without_optin(self):
        sender=Mock(return_value={'message_id':9})
        operations.monitor_cycle(self.folder,self.root,now=self.now,notify=True,sender=sender)
        self.healthy(self.now+130);self.write('quotes',dict(state='failed',at_utc=datetime.fromtimestamp(self.now+130,timezone.utc).isoformat()))
        operations.monitor_cycle(self.folder,self.root,now=self.now+130,notify=True,sender=sender)
        operations.monitor_cycle(self.folder,self.root,now=self.now+131,notify=True,sender=sender)
        self.assertEqual(sender.call_count,1)
        self.healthy(self.now+140);operations.monitor_cycle(self.folder,self.root,now=self.now+140,notify=True,sender=sender)
        self.write('quotes',dict(state='failed',at_utc=datetime.fromtimestamp(self.now+150,timezone.utc).isoformat()))
        operations.monitor_cycle(self.folder,self.root,now=self.now+150,notify=True,sender=sender)
        s=operations.monitor_cycle(self.folder,self.root,now=self.now+151,notify=True,sender=sender)
        self.assertEqual(sender.call_count,1)
        self.assertEqual(s['recent_events'][-1]['delivery'],'COOLDOWN')
        self.paths['calendar'].unlink()
        operations.monitor_cycle(self.folder,self.root,now=self.now+152,notify=False,sender=sender)
        operations.monitor_cycle(self.folder,self.root,now=self.now+153,notify=False,sender=sender)
        self.assertEqual(sender.call_count,1)


class StartupTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name);self.folder=self.root/'analysis/session';self.folder.mkdir(parents=True)
        self.har=self.root/'demo.har';self.har.write_text('fixture only')
        self.cfg=dict(schema_version=1,mode='ANALYSIS_ONLY',enabled=True,folder=str(self.folder),har=str(self.har))
        self.save()
        self.popen=Mock(return_value=SimpleNamespace(pid=123))

    def save(self):
        (self.root/'startup_config.json').write_text(json.dumps(self.cfg))

    def test_recovery_has_fixed_argv_and_respects_persisted_feature_settings(self):
        self.cfg['command']='anything unwanted';self.save()
        s=startup.recover(self.root,popen=self.popen,python='test-python',workspace=self.root)
        self.assertEqual(s['state'],'launched')
        argv=self.popen.call_args.args[0]
        self.assertIn('signaldesk.continuous_analysis',argv)
        for forbidden in ('--allow-demo-orders','--progressive','--enable-learning','--enable-validation','anything unwanted'):
            self.assertNotIn(forbidden,argv)
        self.assertNotIn('shell',self.popen.call_args.kwargs)

    def test_existing_os_lock_prevents_duplicate_launch_without_trusting_pid(self):
        lock=InstanceLock(self.root/'continuous.lock');self.assertTrue(lock.acquire())
        try:s=startup.recover(self.root,popen=self.popen,python='test-python',workspace=self.root)
        finally:lock.close()
        self.assertEqual(s['state'],'already_running');self.popen.assert_not_called()

    def test_bad_path_missing_har_and_disabled_config(self):
        self.cfg['folder']=str(self.root.parent);self.save()
        s=startup.recover(self.root,popen=self.popen)
        self.assertEqual(s['state'],'unavailable');self.popen.assert_not_called()
        self.cfg['folder']=str(self.folder);self.har.unlink();self.save()
        self.assertEqual(startup.recover(self.root,popen=self.popen)['state'],'unavailable')
        self.cfg['enabled']=False;self.save()
        self.assertEqual(startup.recover(self.root,popen=self.popen)['state'],'disabled')


if __name__=='__main__':unittest.main()

import copy
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

from signaldesk.execution_status import current_process_created_at, snapshot


class ExecutionStatusTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.folder = self.root / 'analysis' / 'execution'
        self.source = self.root / 'analysis' / 'canonical'
        self.folder.mkdir(parents=True)
        self.source.mkdir()
        self.record = dict(mode='GUARDED_DEMO_AUTOTRADE', trading_enabled=True,
                           folder=str(self.folder), execution_source=str(self.source),
                           resumed_at=self.iso(9900), deadline_utc=11000, max_trades=100, executor_pid=1234)
        self.status = dict(at_utc=self.iso(10000), mode='DEMO ONLY', quote_source_mode='external_read_only',
                           max_orders=100, deadline_utc=11000, pid=1234, process_started_at=9900.5,
                           external_source=str(self.source / 'analysis.sqlite3'),
                           demo_balance_verified=True, opened_deals_known=True, opened_deals_count=0,
                           state='authenticated', trading_halted=False,
                           execution={'require_confirmed_telegram': True})
        self.info = dict(pid=1234, executable=str(self.root / 'python.exe'), created_ts=9900.5,
                         argv=['python.exe', '-m', 'signaldesk.night', '--allow-demo-orders',
                               '--folder', str(self.folder), '--execution-source', str(self.source),
                               '--max-trades', '100', '--deadline', '11000'])

    @staticmethod
    def iso(value):
        return datetime.fromtimestamp(value, timezone.utc).isoformat()

    def observe(self, now=10001, probe=None):
        (self.root / 'active_demo_session.json').write_text(json.dumps(self.record), encoding='utf-8')
        (self.folder / 'status.json').write_text(json.dumps(self.status), encoding='utf-8')
        before = (self.root / 'active_demo_session.json').read_bytes()
        result = snapshot(self.root, now, process_probe=probe or (lambda pid: self.info))
        self.assertEqual(before, (self.root / 'active_demo_session.json').read_bytes())
        return result

    def test_running_requires_live_identity_account_and_fresh_bound_status(self):
        result = self.observe()
        self.assertTrue(result['active'])
        self.assertTrue(result['monitoring_only'])
        self.assertEqual(result['opened_deals_count'], 0)

    def test_expired_request_never_reported_as_running_or_probed(self):
        def unexpected(pid):
            self.fail('Expired session should not launch process inspection')
        result = self.observe(11000, unexpected)
        self.assertEqual(result['state'], 'expired')
        self.assertFalse(result['active'])
        self.assertIsNone(result['account_verified'])

    def test_dead_process_does_not_inherit_the_old_verified_account(self):
        def missing(pid):
            raise ProcessLookupError()
        result = self.observe(probe=missing)
        self.assertEqual(result['state'], 'stopped')
        self.assertFalse(result['active'])
        self.assertIsNone(result['opened_deals_count'])

    def test_reused_pid_even_with_same_command_is_not_the_executor(self):
        self.info['created_ts'] += 1
        self.assertEqual(self.observe()['reason'], 'DEMO_PROCESS_IDENTITY_MISMATCH')

    def test_legacy_status_without_birth_time_is_unverified(self):
        del self.status['process_started_at']
        self.assertFalse(self.observe()['active'])

    def test_reconnect_never_reuses_previous_account_flags(self):
        for state in ('connecting', 'reconnecting', 'starting', 'unexpected'):
            with self.subTest(state=state):
                self.status['state'] = state
                result = self.observe()
                self.assertFalse(result['active'])
                self.assertIsNone(result['account_verified'])
                self.assertIsNone(result['opened_deals_count'])

    def test_nan_deadline_and_script_with_module_argument_are_not_module_execution(self):
        original = copy.deepcopy(self.info)
        self.info['argv'][self.info['argv'].index('--deadline')+1] = 'nan'
        self.assertFalse(self.observe()['active'])
        self.info = original
        self.info['argv'][1:1] = ['-c', 'print(1)']
        self.assertFalse(self.observe()['active'])

    def test_process_inspection_timeout_reports_unknown_without_raising(self):
        import subprocess
        def timeout(pid):
            raise subprocess.TimeoutExpired('private process inspector', 8)
        result = self.observe(probe=timeout)
        self.assertEqual(result['state'], 'unverified')
        self.assertFalse(result['active'])

    def test_stale_and_future_heartbeat_fail_closed(self):
        for at in (9900, 10010):
            with self.subTest(at=at):
                self.status['at_utc'] = self.iso(at)
                self.assertEqual(self.observe()['state'], 'stale')

    def test_another_module_folder_or_order_cap_is_rejected(self):
        original = copy.deepcopy(self.info)
        for flag, value in (('-m', 'signaldesk.continuous_analysis'), ('--folder', str(self.source)),
                            ('--max-trades', '1'), ('--deadline', '12000')):
            with self.subTest(flag=flag):
                self.info = copy.deepcopy(original)
                self.info['argv'][self.info['argv'].index(flag)+1] = value
                self.assertFalse(self.observe()['active'])

    def test_source_mismatch_and_unconfirmed_delivery_mode_rejected(self):
        self.status['execution']['require_confirmed_telegram'] = False
        self.assertFalse(self.observe()['active'])
        self.status['execution']['require_confirmed_telegram'] = True
        self.status['external_source'] = str(self.folder / 'analysis.sqlite3')
        self.assertFalse(self.observe()['active'])

    def test_unknown_open_deals_is_not_zero_and_halt_is_not_active(self):
        self.status['opened_deals_known'] = False
        self.assertEqual(self.observe()['state'], 'waiting_account')
        self.assertIsNone(self.observe()['opened_deals_count'])
        self.status['opened_deals_known'] = True
        self.status['trading_halted'] = True
        self.assertEqual(self.observe()['state'], 'halted')

    def test_outside_root_is_not_read(self):
        self.record['folder'] = str(self.root.parent)
        self.assertEqual(self.observe()['reason'], 'DEMO_STATUS_UNVERIFIABLE')

    def test_no_session_and_disabled_intent_do_not_probe(self):
        self.assertEqual(snapshot(self.root, 10001)['state'], 'not_configured')
        self.record['trading_enabled'] = False
        self.assertEqual(self.observe()['state'], 'disabled')

    def test_native_birth_time_when_available_is_not_future(self):
        value = current_process_created_at()
        if value is not None:
            import time
            self.assertLessEqual(value, time.time())
            self.assertGreater(value, 0)


if __name__ == '__main__':
    unittest.main()

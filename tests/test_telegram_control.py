"""Owner controls are a separate, durable notification-only authority."""
from copy import deepcopy
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import telegram_control as control


NOW = 1_800_000_000
OWNER = 42


class TransportError(Exception):
    code = 'TELEGRAM_NETWORK'
    uncertain = True


class FakeClient:
    def __init__(self):
        self.calls = []
        self.updates = []
        self.webhook = ''
        self.error = None
        self.on_send = None

    def call(self, method, payload):
        self.calls.append((method, deepcopy(payload)))
        if method == 'getWebhookInfo':
            return dict(url=self.webhook)
        if method == 'getUpdates':
            return [u for u in self.updates if u['update_id'] >= payload['offset']][:payload['limit']]
        if method == 'sendMessage':
            if self.on_send:
                self.on_send()
            if self.error:
                raise self.error
            return dict(message_id=1000 + len(self.calls))
        raise AssertionError('Unexpected API method')


class TelegramControlTests(unittest.TestCase):
    def test_stats_displays_observations_without_counting_them_as_forecast_outcomes(self):
        metrics=dict(windows={'24h':dict(n=0,wins=0,losses=0,ties=0,pending=0,rejected=0)},
            message_categories_24h=dict(forecast=0,emergency_observation=719,unknown=3,
                acknowledged=722,scope='this_source_acknowledged_messages',counts_are_messages_not_forecasts=True))
        text=self.worker._stats_text(metrics)
        self.assertIn('Исходы: 0',text)
        self.assertIn('наблюдения о скачке 719',text)
        self.assertIn('неустановленный тип 3',text)
        self.assertIn('не равнозначно',text)

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / 'data'
        self.folder = Path(temp.name) / 'analysis'
        self.folder.mkdir()
        self.now = NOW
        self.client = FakeClient()
        self.workers = []
        self.worker = self.open_worker()

    def tearDown(self):
        for worker in self.workers:
            worker.close()

    def open_worker(self):
        worker = control.ControlWorker(self.folder, self.root, self.client, OWNER,
                                       bot_username='SignalDesk_test_bot', clock=lambda: self.now)
        self.workers.append(worker)
        return worker

    def restart(self):
        self.worker.close()
        self.workers.remove(self.worker)
        self.worker = self.open_worker()

    def update(self, identity, text='/pause', *, date=None):
        return dict(update_id=identity, message=dict(text=text, date=self.now if date is None else date,
                    chat=dict(id=OWNER, type='private'), **{'from': dict(id=OWNER, is_bot=False)}))

    def write(self, relative, data):
        path = self.folder / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data), encoding='utf-8')
        return path

    def source_identity(self):
        from signaldesk.signal_receipts import source_key
        path = self.folder / 'analysis.sqlite3'
        if not path.exists():
            path.write_bytes(b'local metadata fixture; never opened as a database')
        stat = path.stat()
        return source_key(path), dict(path=str(path.resolve()), device=stat.st_dev, inode=stat.st_ino)

    def write_analytics(self, metrics=None, *, state='ready'):
        from signaldesk.telegram_analytics import VERSION
        key, identity = self.source_identity()
        value = dict(version=VERSION, as_of=self.now, source_key=key, source_identity=identity,
            source_scope='acknowledged_SENT_message_forecasts_not_shadow_or_account_trades',
            account_profit=False, eligible_for_live=False, coverage=dict(mature_pending=0),
            windows={}, guards=[])
        value.update(metrics or {})
        status = dict(version=VERSION, state=state, source_key=key, evaluated_at=value['as_of'])
        self.write('telegram_analytics/metrics.json', value)
        self.write('telegram_analytics/status.json', status)
        return value, status

    def write_strategies(self, *, asof=None, state='collecting'):
        from signaldesk.strategy_lab import VERSION, PROTOCOL_HASH, STRATEGIES
        key, identity = self.source_identity()
        row = dict(n_opportunities=10, n_trades=5, unit_ev=-.04, opportunity_unit_ev=-.02,
                   max_drawdown_units_by_due=1.2)
        value = dict(version=VERSION, protocol_hash=PROTOCOL_HASH, source_key=key,
            source_identity=identity, account_profit=False, eligible_for_live=False,
            as_of=self.now-20 if asof is None else asof,
            strategies={name:dict(row) for name in STRATEGIES})
        status = dict(version=VERSION, state=state, source_key=key,
            source_identity=identity, protocol_hash=PROTOCOL_HASH, evaluated_at=self.now)
        self.write('strategy_lab/metrics.json', value)
        self.write('strategy_lab/status.json', status)
        return value, status

    def replies(self):
        return [payload['text'] for method, payload in self.client.calls if method == 'sendMessage']

    def test_owner_pause_resume_changes_only_manual_notification_state(self):
        guard = self.write('telegram_analytics/guard.json', dict(paused=True, reason='NEGATIVE_EV'))
        original = guard.read_bytes()
        self.client.updates = [self.update(1)]
        self.worker.poll()
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        self.client.updates.append(self.update(2, '/resume'))
        self.worker.poll()
        self.assertFalse(control.read_manual_pause(self.root, self.now)['paused'])
        self.assertEqual(guard.read_bytes(), original)
        self.assertIn('Автостоп', self.replies()[-1])
        self.assertIn('торговля не включалась', self.replies()[-1])
        self.assertTrue(all(method in ('getWebhookInfo', 'getUpdates', 'sendMessage') for method, _ in self.client.calls))

    def test_other_sender_group_bot_forward_and_wrong_bot_mention_have_no_authority(self):
        variants = []
        for edit in ('foreign_chat', 'foreign_sender', 'group', 'bot', 'forward', 'via_bot', 'sender_chat', 'bool_id', 'mention'):
            update = self.update(len(variants) + 1)
            message = update['message']
            if edit == 'foreign_chat':message['chat']['id'] = 999
            elif edit == 'foreign_sender':message['from']['id'] = 999
            elif edit == 'group':message['chat']['type'] = 'supergroup'
            elif edit == 'bot':message['from']['is_bot'] = True
            elif edit == 'forward':message['forward_origin'] = dict(type='user')
            elif edit == 'via_bot':message['via_bot'] = dict(id=1)
            elif edit == 'sender_chat':message['sender_chat'] = dict(id=OWNER)
            elif edit == 'bool_id':message['from']['id'] = True
            else:message['text'] = '/pause@Another_bot'
            variants.append(update)
        variants.append(dict(update_id=10, edited_message=self.update(10)['message']))
        self.client.updates = variants
        self.worker.poll()
        self.assertFalse((self.root / 'telegram/control.json').exists())
        self.assertEqual(self.replies(), [])
        self.assertEqual(self.worker.db.execute('SELECT COUNT(*) FROM commands').fetchone()[0], 0)
        self.assertEqual(self.worker._meta('next_offset'), 11)

    def test_stale_and_future_commands_are_not_applied(self):
        self.client.updates = [self.update(1, date=self.now - 301), self.update(2, date=self.now + 6)]
        self.worker.poll()
        self.assertFalse((self.root / 'telegram/control.json').exists())
        self.assertEqual(self.replies(), [])
        self.client.updates.append(self.update(3, '/pause@signaldesk_TEST_bot', date=self.now + 5))
        self.worker.poll()
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])

    def test_duplicate_unsorted_updates_apply_once_and_offset_is_monotonic(self):
        self.client.updates = [self.update(2, '/resume'), self.update(1), self.update(1)]
        self.worker.poll()
        self.assertFalse(control.read_manual_pause(self.root, self.now)['paused'])
        self.assertEqual(len(self.replies()), 2)
        self.assertEqual(self.worker._meta('next_offset'), 3)
        self.worker.poll()
        self.assertEqual(len(self.replies()), 2)
        self.assertEqual(self.worker._meta('next_offset'), 3)

    def test_durable_intent_and_offset_exist_before_transport(self):
        observed = []
        def verify():
            path = self.root / 'telegram/control.sqlite3'
            with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
                state = db.execute('SELECT state FROM commands WHERE update_id=5').fetchone()[0]
                offset = json.loads(db.execute("SELECT value FROM meta WHERE key='next_offset'").fetchone()[0])
                observed.append((state, offset))
        self.client.on_send = verify
        self.client.updates = [self.update(5)]
        self.worker.poll()
        self.assertEqual(observed, [('SENDING', 6)])

    def test_lost_ack_is_never_replied_again_after_restart(self):
        self.client.error = TransportError('secret token URL must never be shown')
        self.client.updates = [self.update(5)]
        self.worker.poll()
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        self.assertEqual(self.worker.db.execute('SELECT state FROM commands').fetchone()[0], 'UNKNOWN')
        self.restart()
        self.client.error = None
        self.worker.poll()
        self.assertEqual(len(self.replies()), 1)
        status = (self.root / 'telegram/control_status.json').read_text(encoding='utf-8')
        self.assertNotIn('secret', status)

    def test_interrupted_sending_intent_is_unknown_without_retry(self):
        with self.worker.db:
            self.worker.db.execute('INSERT INTO commands VALUES (?,?,?,?,?,?,NULL,NULL)',
                                   (8, 'status', self.now, self.now, 'SENDING', 'old reply'))
            self.worker._advance(8)
        self.restart()
        self.worker.poll()
        self.assertEqual(self.worker.db.execute('SELECT state FROM commands').fetchone()[0], 'UNKNOWN')
        self.assertEqual(self.replies(), [])

    def test_claimed_pause_is_recovered_but_older_intent_cannot_undo_newer_action(self):
        with self.worker.db:
            self.worker.db.execute('INSERT INTO commands VALUES (?,?,?,?,?,NULL,NULL,NULL)',
                                   (8, 'pause', self.now, self.now, 'CLAIMED'))
            self.worker._advance(8)
        self.restart()
        self.worker.poll()
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        with self.worker.db:
            self.worker.db.execute('INSERT INTO commands VALUES (?,?,?,?,?,NULL,NULL,NULL)',
                                   (7, 'resume', self.now, self.now, 'CLAIMED'))
        self.worker.poll()
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        self.assertIn('CONTROL_SUPERSEDED', self.replies()[-1])

    def test_expired_recovered_resume_cannot_clear_pause(self):
        self.client.updates = [self.update(1)]
        self.worker.poll()
        with self.worker.db:
            self.worker.db.execute('INSERT INTO commands VALUES (?,?,?,?,?,NULL,NULL,NULL)',
                                   (2, 'resume', self.now - 301, self.now - 301, 'CLAIMED'))
            self.worker._advance(2)
        self.restart()
        self.worker.poll()
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        self.assertIn('CONTROL_RESUME_WITHHELD', self.replies()[-1])

    def test_corrupt_pause_fails_closed_and_resume_does_not_clear_it(self):
        path = self.root / 'telegram/control.json'
        path.write_text('{bad json', encoding='utf-8')
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        self.client.updates = [self.update(1, '/resume')]
        self.worker.poll()
        self.assertEqual(path.read_text(encoding='utf-8'), '{bad json')
        self.assertIn('CONTROL_RESUME_WITHHELD', self.replies()[-1])
        self.client.updates.append(self.update(2, '/pause'))
        self.worker.poll()
        self.assertTrue(control.read_manual_pause(self.root, self.now)['valid'])

    def test_clock_rollback_has_no_network_or_control_action(self):
        self.worker.poll()
        self.client.calls.clear()
        self.now -= 30
        self.client.updates = [self.update(1)]
        result = self.worker.poll()
        self.assertEqual(result['error_code'], 'CONTROL_CLOCK_ROLLBACK')
        self.assertEqual(self.client.calls, [])
        self.assertFalse((self.root / 'telegram/control.json').exists())

    def test_existing_webhook_is_left_untouched(self):
        self.client.webhook = 'https://other.invalid/private'
        self.client.updates = [self.update(1)]
        result = self.worker.poll()
        self.assertEqual(result['error_code'], 'CONTROL_EXISTING_WEBHOOK')
        self.assertEqual([m for m, _ in self.client.calls], ['getWebhookInfo'])
        self.assertFalse((self.root / 'telegram/control.json').exists())

    def test_stop_file_prevents_polling(self):
        (self.root / 'telegram' / control.STOP).touch()
        self.assertEqual(self.worker.poll()['state'], 'stopped')
        self.assertEqual(self.client.calls, [])

    def test_empty_delivered_stats_are_not_paper_results_or_fake_profit(self):
        self.write('shadow/metrics.json', dict(windows={'24h': dict(n=99999, unit_ev=.5)}))
        self.client.updates = [self.update(1, '/stats')]
        self.worker.poll()
        self.assertIn('недоступна', self.replies()[-1])
        self.assertNotIn('99999', self.replies()[-1])
        self.write_analytics(dict(as_of=self.now,
                   windows={'24h': dict(n=0, wins=0, losses=0, ties=0, pending=0, rejected=0,
                                       unit_ev=None, profit_factor=None, max_drawdown=None)}))
        self.client.updates.append(self.update(2, '/stats'))
        self.worker.poll()
        self.assertIn('EV на единицу ставки: н/д', self.replies()[-1])
        self.assertNotIn('0.0000', self.replies()[-1])

    def test_stats_latency_and_negative_unit_result_are_labeled(self):
        self.write_analytics(dict(as_of=self.now, latency=dict(p50=1.2, p95=4.5),
            windows={'24h': dict(n=100, wins=50, losses=50, ties=0, pending=2, rejected=1,
                                  unit_ev=-.04, profit_factor=.92, max_drawdown=6),
                     '20': dict(n=20, wins=10, unit_ev=-.04), '100': dict(n=100, wins=50, unit_ev=-.04)}))
        self.client.updates = [self.update(1, '/report')]
        self.worker.poll()
        text = self.replies()[-1]
        self.assertIn('-0.0400', text)
        self.assertIn('p50 1.20 с; p95 4.50 с', text)
        self.assertIn('не прибыль счёта', text)
        self.assertIn('ACK не доказывает', text)
        self.assertIn('telegram_analytics/report.md', text)

    def test_pairs_sort_by_support_not_best_return_and_reject_bad_names(self):
        self.write_analytics(dict(as_of=self.now, pair_hours=[
            dict(asset='GOOD', utc_hour=1, n=5, unit_ev=.9),
            dict(asset='LARGE_otc', utc_hour=4, n=100, unit_ev=-.2),
            dict(asset='https://secret.invalid', utc_hour=2, n=1000, unit_ev=1)]))
        self.client.updates = [self.update(1, '/pairs')]
        self.worker.poll()
        text = self.replies()[-1]
        self.assertLess(text.index('LARGE_otc'), text.index('GOOD'))
        self.assertNotIn('secret', text)
        self.assertIn('размеру выборки', text)
        self.assertIn('UTC', text)

    def test_errors_show_only_fixed_safe_codes(self):
        self.write('operations/status.json', dict(issues=[
            dict(service='telegram', code='TIMEOUT', reason='UNAVAILABLE'),
            dict(service='https://token.invalid', code='private/path', reason='secret text with spaces')]))
        self.client.updates = [self.update(1, '/errors')]
        self.worker.poll()
        text = self.replies()[-1]
        self.assertIn('TIMEOUT', text)
        self.assertNotIn('token', text)
        self.assertNotIn('private/path', text)
        self.assertNotIn('secret', text)

    def test_status_uses_current_local_data_and_does_not_claim_trading(self):
        self.write('status.json', dict(at_utc=datetime.fromtimestamp(self.now, timezone.utc).isoformat(),
                                     state='collecting', fresh_assets=42, available=45))
        self.write('learning/status.json', dict(successful_fits=8))
        self.write('archive_audit/status.json', dict(processed_frozen=100, frozen_total=100))
        self.client.updates = [self.update(1, '/status')]
        self.worker.poll()
        text = self.replies()[-1]
        self.assertIn('свежих 42 / 45', text)
        self.assertIn('8 циклов', text)
        self.assertIn('заявки сборщика выключены', text)
        self.assertIn('Отдельный DEMO-исполнитель: not_configured', text)

    def test_bad_reply_ack_is_unknown_and_poll_reply_attempts_are_bounded(self):
        self.client.error = TransportError('not logged')
        self.client.updates = [self.update(i, '/status') for i in range(1, 10)]
        self.worker.poll()
        self.assertEqual(len(self.replies()), 3)
        self.assertEqual(self.worker._meta('next_offset'), 4)
        self.assertEqual(self.worker.db.execute("SELECT COUNT(*) FROM commands WHERE state='UNKNOWN'").fetchone()[0], 3)

    def test_help_for_unknown_owner_command_does_not_echo_input(self):
        self.client.updates = [self.update(1, '/supersecret')]
        self.worker.poll()
        self.assertEqual(self.replies(), [control.HELP])
        self.assertEqual(self.worker.db.execute('SELECT command FROM commands').fetchone()[0], 'help')

    def test_invalid_updates_leave_offset_unchanged(self):
        self.client.updates = [self.update(True)]
        result = self.worker.poll()
        self.assertEqual(result['error_code'], 'CONTROL_UPDATES_INVALID')
        self.assertEqual(self.worker._meta('next_offset', 0), 0)
        self.assertEqual(self.replies(), [])

    def test_manual_pause_invalid_time_and_dangling_link_fail_closed(self):
        self.assertFalse(control.read_manual_pause(self.root, self.now)['paused'])
        self.assertTrue(control.read_manual_pause(self.root, float('nan'))['paused'])
        with patch.object(control.Path, 'is_symlink', return_value=True):
            self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        path = self.root / 'telegram/control.json'
        path.write_text(json.dumps(dict(version=1, notifications_paused=False,
                                       changed_at=self.now + 6, update_id=1)), encoding='utf-8')
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])

    def test_huge_integer_control_clock_and_changed_at_fail_closed(self):
        giant = 10**1000
        self.assertTrue(control.read_manual_pause(self.root, giant)['paused'])
        path = self.root/'telegram/control.json'
        path.write_text(json.dumps(dict(version=1, notifications_paused=False,
            changed_at=giant, update_id=1)), encoding='utf-8')
        self.assertTrue(control.read_manual_pause(self.root, self.now)['paused'])
        self.assertFalse(control._number(giant))

    def test_status_includes_fresh_counts_without_private_selection_details(self):
        from signaldesk.signal_receipts import source_key
        path=self.root/'telegram/selection_status.json'
        doc=dict(at_utc=datetime.fromtimestamp(NOW,timezone.utc).isoformat(),
            source_key=source_key(self.folder/'analysis.sqlite3'),token='PRIVATE',
            candidate_admission=dict(as_of=NOW,candidates_tested=9,admitted=0,rejected=9,
                reason_counts={'ADMISSION_NON_POSITIVE_ADJUSTED_EV':9}))
        path.write_text(json.dumps(doc))
        value=self.worker._reply('status',NOW)
        self.assertIn('Рассмотрено 9',value)
        self.assertNotIn('PRIVATE',value)
        self.assertNotIn('Рассмотрено 9',self.worker._reply('status',NOW+100))
        doc['source_key']='other'
        path.write_text(json.dumps(doc))
        self.assertNotIn('Рассмотрено 9',self.worker._reply('status',NOW))
        self.assertFalse(self.client.calls)

    def test_cli_once_uses_paired_config_and_closes_without_order_api(self):
        config = dict(chat_id=OWNER, bot_username='SignalDesk_test_bot', bot_id=None)
        with patch('signaldesk.telegram_setup.load_config', return_value=config), \
                patch('signaldesk.telegram_setup.load_token', return_value='not-a-real-token'), \
                patch('signaldesk.telegram_notify.TelegramClient', return_value=self.client):
            code = control.main(['--folder', str(self.folder), '--root', str(self.root), '--once'])
        self.assertEqual(code, 0)
        result = json.loads((self.root / 'telegram/control_status.json').read_text(encoding='utf-8'))
        self.assertEqual(result['state'], 'stopped')
        self.assertFalse(result['trading_enabled'])

    def test_command_connection_is_released_before_next_poll(self):
        config=dict(chat_id=OWNER,bot_username='SignalDesk_test_bot',bot_id=None)
        with patch('signaldesk.telegram_setup.load_config',return_value=config), \
                patch('signaldesk.telegram_setup.load_token',return_value='not-a-real-token'), \
                patch('signaldesk.telegram_notify.TelegramClient',return_value=self.client), \
                patch('signaldesk.telegram_poll.PollTransport') as factory:
            factory.return_value.stats={}
            code=control.main(['--folder',str(self.folder),'--root',str(self.root),'--once'])
        self.assertEqual(code,0)
        self.assertEqual(factory.return_value.close.call_count,2)
        self.assertEqual(sum(m=='getUpdates' for m,_ in self.client.calls),1)

    def test_pairing_change_cannot_replay_another_owners_command_history(self):
        with self.assertRaisesRegex(ValueError, 'PAIRING_BINDING_MISMATCH'):
            control.ControlWorker(self.folder, self.root, self.client, OWNER + 1, clock=lambda: self.now)
        with self.assertRaisesRegex(ValueError, 'PAIRING_BINDING_MISMATCH'):
            control.ControlWorker(self.folder, self.root, self.client, OWNER, bot_id=999, clock=lambda: self.now)
        self.assertEqual(self.replies(), [])

    def test_recovered_ready_stats_are_refreshed_before_first_http(self):
        with self.worker.db:
            self.worker.db.execute('INSERT INTO commands VALUES (?,?,?,?,?,?,NULL,NULL)',
                                   (8, 'stats', self.now, self.now, 'READY', 'old private misleading stats'))
            self.worker._advance(8)
        self.restart()
        self.worker.poll()
        self.assertNotIn('old private', self.replies()[-1])
        self.assertIn('недоступна', self.replies()[-1])

    def test_invalid_positive_ack_is_unknown(self):
        original = self.client.call
        def malformed(method, payload):
            result = original(method, payload)
            return dict(message_id=True) if method == 'sendMessage' else result
        self.client.call = malformed
        self.client.updates = [self.update(1)]
        self.worker.poll()
        self.assertEqual(self.worker.db.execute('SELECT state,error_code FROM commands').fetchone(),
                         ('UNKNOWN', 'CONTROL_REPLY_ACK_INVALID'))

    def test_default_runtime_root_is_separate_from_pairing_configuration(self):
        runtime = self.root.parent / 'different-runtime-root'
        config = dict(chat_id=OWNER, bot_username='SignalDesk_test_bot', bot_id=77)
        with patch('signaldesk.telegram_setup.load_config', return_value=config) as load, \
                patch('signaldesk.telegram_setup.load_token', return_value='not-a-real-token'), \
                patch('signaldesk.telegram_notify.TelegramClient', return_value=self.client), \
                patch('signaldesk.telegram_notify.data_folder', return_value=runtime):
            code = control.main(['--folder', str(self.folder), '--once'])
        self.assertEqual(code, 0)
        load.assert_called_once_with()
        self.assertTrue((runtime / 'telegram/control_status.json').is_file())
        with closing(sqlite3.connect(runtime / 'telegram/control.sqlite3')) as db:
            bound = json.loads(db.execute("SELECT value FROM meta WHERE key='pairing'").fetchone()[0])
        self.assertEqual(bound, dict(owner_id=OWNER, bot_id=77))

    def test_stale_delivered_metrics_do_not_become_current_statistics(self):
        self.write_analytics(dict(as_of=self.now - 91,
            windows={'24h': dict(n=99999, unit_ev=1)}))
        self.client.updates = [self.update(1, '/stats')]
        self.worker.poll()
        self.assertIn('устарела', self.replies()[-1])
        self.assertNotIn('99999', self.replies()[-1])

    def test_partial_or_mismatched_metrics_are_never_current_delivered_statistics(self):
        for field in ('partial', 'missing_status', 'generation', 'source_key', 'identity', 'version',
                      'future', 'mature_pending', 'paper_scope'):
            with self.subTest(field=field):
                value, status = self.write_analytics(dict(windows={'24h':dict(n=99999, unit_ev=.5)}))
                if field == 'partial':status['state'] = 'partial'
                elif field == 'missing_status':
                    (self.folder/'telegram_analytics/status.json').unlink()
                elif field == 'generation':status['evaluated_at'] -= 1
                elif field == 'source_key':value['source_key'] = 'another_source'
                elif field == 'identity':value['source_identity']['inode'] += 1
                elif field == 'version':status['version'] = 'another_version'
                elif field == 'future':value['as_of'] = status['evaluated_at'] = self.now+6
                elif field == 'mature_pending':value['coverage']['mature_pending'] = 1
                else:value['source_scope'] = 'paper_receipts'
                self.write('telegram_analytics/metrics.json', value)
                if field != 'missing_status':self.write('telegram_analytics/status.json', status)
                text = self.worker._reply('stats', self.now)
                self.assertIn('неполна', text)
                self.assertNotIn('99999', text)

    def test_source_file_replacement_invalidates_previously_bound_statistics(self):
        self.write_analytics(dict(windows={'24h':dict(n=99999, unit_ev=.5)}))
        original = self.folder/'analysis.sqlite3'
        replacement = self.folder/'replacement'
        replacement.write_bytes(b'different source inode')
        replacement.replace(original)
        text = self.worker._reply('stats', self.now)
        self.assertIn('недоступна', text)
        self.assertNotIn('99999', text)

    def test_report_contains_five_strategies_and_auto_pauses_on_the_phone(self):
        from signaldesk.signal_receipts import RULE_VERSION
        self.write_analytics(dict(windows={'24h':dict(n=40, wins=18, losses=22, ties=0, unit_ev=-.136)},
            guards=[dict(asset='EURUSD_otc', model_version=RULE_VERSION, paused=True,
                         reason='DELIVERED_ROLLING_NEGATIVE_EV')]))
        self.write_strategies()
        self.client.updates = [self.update(1, '/report')]
        self.worker.poll()
        text = self.replies()[-1]
        for label in ('SMA 3/10', 'EMA 5/20', 'Donchian 20', 'RSI 14', 'Momentum 5'):
            self.assertIn(label, text)
        self.assertIn('EV/прогноз -0.0400, EV/возможность -0.0200', text)
        self.assertIn('EURUSD_otc', text)
        self.assertIn('DELIVERED_ROLLING_NEGATIVE_EV', text)
        self.assertIn('не прибыль счёта', text)
        self.assertIn('автоматически не выбирается', text)
        self.assertLessEqual(len(text), 3000)
        self.assertFalse((self.root/'telegram/control.json').exists())

    def test_report_does_not_invent_trade_ev_for_abstaining_or_empty_strategy(self):
        self.write_analytics()
        value, _ = self.write_strategies()
        value['strategies']['rsi14'].update(n_trades=0, unit_ev=999)
        value['strategies']['momentum5'].update(n_opportunities=0, n_trades=0,
            unit_ev=999, opportunity_unit_ev=999, max_drawdown_units_by_due=None)
        self.write('strategy_lab/metrics.json', value)
        text = self.worker._reply('report', self.now)
        self.assertIn('RSI 14: возможности 10, прогнозы 0; EV/прогноз н/д, EV/возможность -0.0200', text)
        self.assertIn('Momentum 5: возможности 0, прогнозы 0; EV/прогноз н/д, EV/возможность н/д', text)
        self.assertNotIn('999', text)

    def test_report_rejects_partial_stale_unbound_or_future_strategy_metrics(self):
        self.write_analytics()
        for field in ('partial', 'stale', 'generation', 'protocol', 'protocol_status', 'identity', 'source_key', 'rules'):
            with self.subTest(field=field):
                value, status = self.write_strategies()
                value['strategies']['sma3_10']['unit_ev'] = 999
                if field == 'partial':status['state'] = 'partial'
                elif field == 'stale':value['as_of'] = self.now-121
                elif field == 'generation':value['as_of'] = self.now+1
                elif field == 'protocol':value['protocol_hash'] = 'wrong'
                elif field == 'protocol_status':status['protocol_hash'] = 'wrong'
                elif field == 'identity':value['source_identity']['inode'] += 1
                elif field == 'source_key':status['source_key'] = 'wrong'
                else:del value['strategies']['rsi14']
                self.write('strategy_lab/metrics.json', value)
                self.write('strategy_lab/status.json', status)
                text = self.worker._reply('report', self.now)
                self.assertIn('Текущая проверенная сводка стратегий недоступна, неполна или устарела', text)
                self.assertNotIn('999', text)

    def test_report_bounds_and_filters_guard_details_without_hiding_counts(self):
        self.write_analytics(dict(guards=[dict(asset='EURUSD_otc', model_version='v'*64,
            paused=True, reason='DELIVERED_DATA_QUALITY_UNRESOLVED') for _ in range(1000)]))
        self.write_strategies()
        text = self.worker._reply('report', self.now)
        self.assertLessEqual(len(text), 3000)
        self.assertIn('Ещё активных пауз: 997', text)
        self.assertIn('Momentum 5', text)
        value, _ = self.write_analytics(dict(guards=[dict(asset='https://private.invalid',
            model_version='secret/path', reason='secret text', paused=True)]))
        text = self.worker._reply('report', self.now)
        self.assertNotIn('private.invalid', text)
        self.assertNotIn('secret', text)
        self.assertIn('UNKNOWN_ASSET', text)

    def test_report_handles_malformed_guard_states_and_unhashable_reason(self):
        for guards in ([dict(paused='yes')], [dict(paused=True, asset='EURUSD', reason=['bad'])],
                       [dict(paused=False)]*1001):
            with self.subTest(guards_type=type(guards[0].get('reason')).__name__, size=len(guards)):
                self.write_analytics(dict(guards=guards))
                text = self.worker._reply('report', self.now)
                self.assertLessEqual(len(text), 3000)
                self.assertNotIn("['bad']", text)
                if len(guards) == 1 and guards[0].get('paused') is True:
                    self.assertIn('DELIVERED_AUTO_PAUSE_ACTIVE', text)
                else:
                    self.assertIn('Состояние недоступно или неполно', text)

    def test_control_database_hardlink_cannot_modify_the_readonly_source(self):
        source = self.folder/'analysis.sqlite3'
        source.write_bytes(b'protected source bytes, not a control database')
        original = source.read_bytes()
        root = self.root/'source-link'
        state = root/'telegram';state.mkdir(parents=True)
        (state/'control.sqlite3').hardlink_to(source)
        with self.assertRaisesRegex(ValueError, 'CONTROL_STORAGE_ALIAS'):
            control.ControlWorker(self.folder, root, self.client, OWNER, clock=lambda:self.now)
        self.assertEqual(source.read_bytes(), original)
        self.assertEqual(list(state.iterdir()), [state/'control.sqlite3'])
        self.assertEqual(self.client.calls, [])

    def test_control_database_hardlink_cannot_modify_the_delivery_ledger(self):
        root = self.root/'delivery-link'
        state = root/'telegram';state.mkdir(parents=True)
        ledger = state/'delivery.sqlite3'
        ledger.write_bytes(b'protected delivery ledger bytes')
        original = ledger.read_bytes()
        (state/'control.sqlite3').hardlink_to(ledger)
        with patch('signaldesk.telegram_setup.load_config') as load:
            code = control.main(['--folder',str(self.folder),'--root',str(root),'--once'])
        self.assertEqual(code, 1)
        load.assert_not_called()
        self.assertEqual(ledger.read_bytes(), original)
        self.assertFalse((state/control.STATUS).exists())
        self.assertFalse((state/'control.lock').exists())

    def test_source_hardlink_as_sqlite_journal_is_rejected_before_connection(self):
        source = self.folder/'analysis.sqlite3'
        source.write_bytes(b'protected source bytes')
        root = self.root/'journal-link'
        state = root/'telegram';state.mkdir(parents=True)
        (state/'control.sqlite3-journal').hardlink_to(source)
        with self.assertRaisesRegex(ValueError, 'CONTROL_STORAGE_ALIAS'):
            control.ControlWorker(self.folder,root,self.client,OWNER,clock=lambda:self.now)
        self.assertEqual(source.read_bytes(), b'protected source bytes')
        self.assertFalse((state/'control.sqlite3').exists())


if __name__ == '__main__':
    unittest.main()

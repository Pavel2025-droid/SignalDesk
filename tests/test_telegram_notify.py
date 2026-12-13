"""Synthetic WAL databases and fake HTTP only; no user data or Telegram access."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, Mock, patch
import urllib.error

from signaldesk import telegram_notify as tg


SCHEMA = '''
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,
    due REAL,entry_ts REAL,entry REAL,direction TEXT,status TEXT);
CREATE TABLE quotes(asset TEXT,ts REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
CREATE TABLE bars(asset TEXT,minute INTEGER,PRIMARY KEY(asset,minute));
'''
TOKEN = '123456789:' + 'x' * 35


class TelegramNotifyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.path = self.root / 'session' / 'analysis.sqlite3'
        self.writer = self.database(self.path)
        self.now = [1801.0]
        self.store = tg.DeliveryStore(self.root / 'telegram', self.path)
        self.addCleanup(self.store.close)
        self.client = Mock()
        self.client.call.return_value = {'message_id': 12}
        self.notifier = tg.Notifier(self.client, 123, self.store,
            clock=lambda: self.now[0], sleeper=lambda sec: self.now.__setitem__(0, self.now[0] + sec))
        # Attach before new predictions arrive; initial history is intentionally skipped.
        self.notifier.poll(self.path)

    def database(self, path):
        path.parent.mkdir(parents=True)
        writer = sqlite3.connect(path)
        writer.execute('PRAGMA journal_mode=WAL')
        writer.executescript(SCHEMA)
        self.addCleanup(writer.close)
        return writer

    def signal(self, pid=1, asset='EURUSD_otc', writer=None, **overrides):
        writer = writer or self.writer
        values = dict(id=pid, asset=asset, model=tg.MODEL, created=1801., due=1861.,
                      entry_ts=1801., entry=1.25, direction='call', status='PENDING')
        values.update(overrides)
        writer.execute('INSERT INTO predictions VALUES (?,?,?,?,?,?,?,?,?)', tuple(values.values()))
        writer.execute('INSERT OR IGNORE INTO quotes VALUES (?,?,?,?)', (asset, 1801., 'stream', 1801.))
        writer.executemany('INSERT OR IGNORE INTO bars VALUES (?,?)', [(asset, 1740 - i * 60) for i in range(10)])
        writer.commit()

    def test_fresh_prediction_format_all_assets_and_read_only_source(self):
        self.signal()
        self.signal(2, 'USDJPY', direction='put')
        self.signal(3, 'AMAZON', direction='call')
        before = list(self.writer.iterdump())
        self.assertEqual(self.notifier.poll(self.path), 3)
        args = self.client.call.call_args.args
        self.assertEqual(args[0], 'sendMessage')
        self.assertEqual(args[1]['chat_id'], 123)
        text = args[1]['text']
        self.assertIn('EUR/USD OTC (EURUSD_otc) · 🟢 ↑ ВВЕРХ', text)
        self.assertIn('USD/JPY (USDJPY) · 🔴 ↓ ВНИЗ', text)
        self.assertIn('AMAZON', text)
        self.assertNotIn('AMA/ZON', text)
        self.assertIn('03:30:01–03:31:01 МСК', text)
        self.assertIs(args[1]['allow_paid_broadcast'], False)
        self.assertEqual(list(self.writer.iterdump()), before)
        readonly = tg.open_source(self.path)
        self.addCleanup(readonly.close)
        with self.assertRaises(sqlite3.OperationalError):
            readonly.execute('DELETE FROM predictions')

    def test_restart_does_not_resend_confirmed_or_uncertain_delivery(self):
        self.signal()
        self.client.call.side_effect = tg.TelegramError('TELEGRAM_TRANSPORT_ERROR', uncertain=True)
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.store.db.execute('SELECT status FROM deliveries').fetchall(), [('UNKNOWN',)])
        restarted = tg.DeliveryStore(self.root / 'telegram', self.path)
        self.addCleanup(restarted.close)
        notifier = tg.Notifier(self.client, 123, restarted, clock=lambda: self.now[0])
        notifier.poll(self.path)
        self.assertEqual(self.client.call.call_count, 1)

    def test_interrupted_claim_is_unknown_on_reopen(self):
        self.signal()
        source = 'synthetic-source'
        db = tg.open_source(self.path)
        self.addCleanup(db.close)
        _, signals = tg.read_signals(db, 0, 1801)
        batches = list(tg.message_batches(signals, 1801))
        with self.store.db:
            self.store.db.execute('INSERT INTO cursors VALUES (?,0,NULL)', (source,))
        self.store.claim(source, 1, batches, 1801)
        reopened = tg.DeliveryStore(self.root / 'telegram', self.path)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.db.execute('SELECT status,code FROM deliveries').fetchall(),
                         [('UNKNOWN', 'INTERRUPTED_SEND')])
        self.client.call.assert_not_called()

    def test_history_present_at_initial_attachment_is_not_replayed(self):
        path = self.root / 'other' / 'analysis.sqlite3'
        writer = self.database(path)
        self.signal(writer=writer)
        self.notifier.poll(path)
        self.client.call.assert_not_called()

    def test_same_id_in_different_session_is_independent(self):
        self.signal()
        self.assertEqual(self.notifier.poll(self.path), 1)
        path = self.root / 'new' / 'analysis.sqlite3'
        writer = self.database(path)
        self.notifier.poll(path)
        self.signal(writer=writer)
        self.assertEqual(self.notifier.poll(path), 1)
        self.assertEqual(self.client.call.call_count, 2)

    def test_replaced_same_path_database_is_refused_instead_of_silently_skipped(self):
        self.signal()
        self.notifier.poll(self.path)
        self.notifier.poll(self.path)  # Persist the first-row fingerprint.
        with self.writer:
            self.writer.execute("UPDATE predictions SET direction='put' WHERE id=1")
        with self.assertRaisesRegex(ValueError, 'заменена'):
            self.notifier.poll(self.path)
        self.assertEqual(self.client.call.call_count, 1)

    def test_invalid_expired_future_and_non_minute_forecasts_are_skipped(self):
        variants = [dict(created=1790, due=1850), dict(created=1802, due=1862),
                    dict(due=1921), dict(entry_ts=1790), dict(entry=float('inf')),
                    dict(entry=None), dict(direction='BUY'), dict(status='CLOSED'),
                    dict(model='unknown'), dict(asset='bad\nasset')]
        for pid, values in enumerate(variants, 1):
            self.signal(pid, **values)
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.client.call.assert_not_called()

    def test_stale_stream_history_only_missing_entry_and_old_bars_rejected(self):
        for pid, asset in enumerate(('STALE', 'HISTORY', 'NOENTRY', 'OLDBARS'), 1):
            self.signal(pid, asset)
        with self.writer:
            self.writer.execute("UPDATE quotes SET received=1700 WHERE asset='STALE'")
            self.writer.execute("UPDATE quotes SET kind='history' WHERE asset='HISTORY'")
            self.writer.execute("UPDATE quotes SET ts=1800 WHERE asset='NOENTRY'")
            self.writer.execute("DELETE FROM bars WHERE asset='OLDBARS' AND minute=1740")
            self.writer.execute("INSERT INTO bars VALUES ('OLDBARS',1140)")
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.client.call.assert_not_called()

    def test_delayed_entry_quote_is_retried_once_and_not_replayed_after_restart(self):
        self.signal()
        with self.writer:
            self.writer.execute('DELETE FROM quotes')
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.client.call.assert_not_called()

        self.now[0] = 1803.
        with self.writer:
            self.writer.execute('INSERT INTO quotes VALUES (?,?,?,?)',
                                ('EURUSD_otc', 1801., 'stream', 1803.))
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertEqual(self.notifier.poll(self.path), 0)
        reopened = tg.DeliveryStore(self.root / 'telegram', self.path)
        self.addCleanup(reopened.close)
        restarted = tg.Notifier(self.client, 123, reopened, clock=lambda: self.now[0])
        self.assertEqual(restarted.poll(self.path), 0)
        self.assertEqual(self.client.call.call_count, 1)

    def test_delayed_row_preserves_order_without_replaying_ready_prefix(self):
        self.signal(1, 'FIRST')
        self.signal(2, 'SECOND')
        self.signal(3, 'THIRD')
        with self.writer:
            self.writer.execute("DELETE FROM quotes WHERE asset='SECOND'")
        self.assertEqual(self.notifier.poll(self.path), 1)
        first_text = self.client.call.call_args.args[1]['text']
        self.assertIn('FIRST', first_text)
        self.assertNotIn('SECOND', first_text)
        self.assertNotIn('THIRD', first_text)
        self.assertEqual(self.notifier.poll(self.path), 0)

        self.now[0] = 1803.
        with self.writer:
            self.writer.execute('INSERT INTO quotes VALUES (?,?,?,?)',
                                ('SECOND', 1801., 'stream', 1803.))
        self.assertEqual(self.notifier.poll(self.path), 2)
        second_text = self.client.call.call_args.args[1]['text']
        self.assertNotIn('FIRST', second_text)
        self.assertLess(second_text.index('SECOND'), second_text.index('THIRD'))
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.client.call.call_count, 2)

    def test_expired_missing_entry_unblocks_later_fresh_prediction(self):
        self.signal(1, 'EXPIRED')
        with self.writer:
            self.writer.execute('DELETE FROM quotes')
        self.assertEqual(self.notifier.poll(self.path), 0)

        self.now[0] = 1807.
        self.signal(2, 'FRESH', created=1807., due=1867., entry_ts=1807.)
        with self.writer:
            self.writer.execute("UPDATE quotes SET ts=1807,received=1807 WHERE asset='FRESH'")
        self.assertEqual(self.notifier.poll(self.path), 1)
        text = self.client.call.call_args.args[1]['text']
        self.assertIn('FRESH', text)
        self.assertNotIn('EXPIRED', text)
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.client.call.call_count, 1)

    def test_uncommitted_writer_is_not_exposed_but_committed_wal_is(self):
        self.signal()
        self.writer.execute("UPDATE predictions SET direction='put' WHERE id=1")
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertIn('↑ ВВЕРХ', self.client.call.call_args.args[1]['text'])
        self.writer.rollback()
        self.assertTrue(Path(str(self.path) + '-wal').exists())

    def test_network_delay_expires_second_chunk(self):
        self.signal()
        self.signal(2, 'USDJPY')
        def slow_send(*args):
            self.now[0] += 6
            return {'message_id': 1}
        self.client.call.side_effect = slow_send
        with patch.object(tg, 'MAX_MESSAGE', 180):
            self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertEqual(self.client.call.call_count, 1)
        self.assertEqual(self.store.db.execute('SELECT status FROM deliveries ORDER BY rowid').fetchall(),
                         [('SENT',), ('SKIPPED',)])

    def test_rate_limit_prevents_catchup_of_stale_chunks(self):
        self.signal()
        self.signal(2, 'USDJPY')
        self.client.call.side_effect = tg.TelegramError('TELEGRAM_HTTP_429', retry_after=10)
        with patch.object(tg, 'MAX_MESSAGE', 180):
            self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.client.call.call_count, 1)
        self.assertEqual(self.store.db.execute('SELECT status FROM deliveries ORDER BY rowid').fetchall(),
                         [('REJECTED',), ('SKIPPED',)])

    def test_schema_guard_rejects_main_app_database_and_missing_path(self):
        wrong = self.root / 'signaldesk.sqlite3'
        db = sqlite3.connect(wrong)
        db.execute('CREATE TABLE predictions(id INTEGER,asset TEXT)')
        db.close()
        with self.assertRaisesRegex(ValueError, 'analysis.sqlite3'):
            tg.open_source(wrong)
        missing = self.root / 'missing.sqlite3'
        with self.assertRaises(sqlite3.Error):
            tg.open_source(missing)
        self.assertFalse(missing.exists())

    def test_state_must_be_separate_from_source(self):
        with self.assertRaises(ValueError):
            tg.DeliveryStore(self.path.parent, self.path)

    def test_newer_demo_pointer_takes_precedence_over_old_analysis(self):
        pointers = self.root / 'pointers'
        pointers.mkdir()
        other = self.root / 'next' / 'analysis.sqlite3'
        self.database(other)
        for name, path, stamp in [('active_analysis_session.json', self.path, 100),
                                  ('active_demo_session.json', other, 200)]:
            pointer = pointers / name
            pointer.write_text(json.dumps({'folder': str(path.parent)}), encoding='utf-8-sig')
            os.utime(pointer, (stamp, stamp))
        with patch.object(tg, 'data_folder', return_value=pointers):
            self.assertEqual(tg.resolve_source(), other.resolve())

    def test_missing_config_is_clear_and_preview_needs_no_credential(self):
        from signaldesk.telegram_setup import SetupError
        output = io.StringIO()
        with patch('signaldesk.telegram_setup.load_config', side_effect=SetupError('CONFIG_MISSING')), redirect_stdout(output):
            self.assertEqual(tg.main(['--folder', str(self.path.parent), '--once']), 1)
        self.assertIn('SETUP_TELEGRAM.cmd', output.getvalue())
        output = io.StringIO()
        with patch('signaldesk.telegram_setup.load_token') as token, redirect_stdout(output):
            self.assertEqual(tg.main(['--folder', str(self.path.parent), '--preview']), 0)
            token.assert_not_called()

    def test_import_does_not_load_broker_or_ui_or_read_credentials(self):
        code = "import sys; import signaldesk.telegram_notify; assert not any('signaldesk.'+n in sys.modules for n in ('night','live','app','staking','telegram_setup','credentials')); print('OK')"
        result = subprocess.run([sys.executable, '-E', '-s', '-c', code], text=True, capture_output=True,
                                cwd=Path(__file__).parents[1], timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)


class TelegramClientTests(unittest.TestCase):
    def test_post_is_plain_text_fixed_https_and_response_checked(self):
        response = Mock()
        response.read.return_value = b'{"ok":true,"result":{"message_id":12}}'
        opener = MagicMock()
        opener.open.return_value.__enter__.return_value = response
        client = tg.TelegramClient(TOKEN, opener=opener)
        result = client.call('sendMessage', {'chat_id': 123, 'text': 'test'})
        self.assertEqual(result, {'message_id': 12})
        request = opener.open.call_args.args[0]
        self.assertTrue(request.full_url.startswith('https://api.telegram.org/bot'))
        self.assertEqual(request.method, 'POST')
        with self.assertRaises(tg.TelegramError):
            client.call('deleteWebhook')

    def test_transport_error_never_reveals_token_url(self):
        opener = MagicMock()
        opener.open.side_effect = urllib.error.URLError('https://api.telegram.org/bot' + TOKEN)
        with self.assertRaises(tg.TelegramError) as error:
            tg.TelegramClient(TOKEN, opener=opener).call('sendMessage', {'chat_id': 1})
        self.assertIs(error.exception.uncertain, True)
        self.assertNotIn(TOKEN, str(error.exception))

    def test_http_429_parses_only_retry_after_and_closes_error(self):
        opener = MagicMock()
        failure = urllib.error.HTTPError('https://api.telegram.org/bot' + TOKEN, 429, TOKEN, {},
            io.BytesIO(json.dumps({'ok': False, 'description': TOKEN, 'parameters': {'retry_after': 10}}).encode()))
        opener.open.side_effect = failure
        with self.assertRaises(tg.TelegramError) as error:
            tg.TelegramClient(TOKEN, opener=opener).call('sendMessage')
        self.assertEqual(error.exception.retry_after, 10)
        self.assertFalse(error.exception.uncertain)
        self.assertNotIn(TOKEN, str(error.exception))

    def test_redirect_and_malformed_success_are_uncertain(self):
        with self.assertRaises(tg.TelegramError):
            tg._NoRedirect().redirect_request(None, None, 302, '', {}, 'http://example.com')
        response = Mock()
        response.read.return_value = b'not json'
        opener = MagicMock()
        opener.open.return_value.__enter__.return_value = response
        with self.assertRaises(tg.TelegramError) as error:
            tg.TelegramClient(TOKEN, opener=opener).call('sendMessage')
        self.assertTrue(error.exception.uncertain)


if __name__ == '__main__':
    unittest.main()

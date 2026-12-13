"""Bounded source scans and cancellation; temporary SQLite and fake HTTP only."""
from pathlib import Path
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from signaldesk import telegram_notify as tg
from test_telegram_notify import SCHEMA

LONG_QUERY = 'WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n) SELECT sum(x) FROM n'


class TelegramPollBudgetTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / 'source' / 'analysis.sqlite3'
        self.path.parent.mkdir()
        self.writer = sqlite3.connect(self.path)
        self.addCleanup(self.writer.close)
        self.writer.execute('PRAGMA journal_mode=WAL')
        self.writer.executescript(SCHEMA)
        self.store = tg.DeliveryStore(self.root / 'telegram', self.path)
        self.addCleanup(self.store.close)
        self.client = Mock()
        self.client.call.return_value = {'message_id': 7}
        self.notifier = tg.Notifier(self.client, 123, self.store, clock=lambda: 1801., source_poll_seconds=.05)

    def heavy(self, path):
        db = tg.open_source(path)
        self.last_source = db
        try:
            db.execute('BEGIN')
            db.execute(LONG_QUERY).fetchone()
            self.client.call('sendMessage', {})  # Must never reach partial output.
            return 1
        finally:
            db.close()

    def test_sql_deadline_is_unavailable_and_source_is_closed_without_send(self):
        self.notifier._poll = self.heavy
        started = time.monotonic()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertLess(time.monotonic() - started, 1)
        self.assertEqual(self.notifier.last_poll_status['error_code'], 'SOURCE_POLL_BUDGET_EXCEEDED')
        self.assertEqual(self.notifier.last_poll_status['state'], 'unavailable')
        self.client.call.assert_not_called()
        self.assertIsNone(tg._SOURCE_POLL.get())
        with self.assertRaises(sqlite3.ProgrammingError):
            _ = self.last_source.in_transaction

    def test_stop_request_interrupts_a_running_sql_scan(self):
        self.notifier.source_poll_seconds = 5
        self.notifier._poll = self.heavy
        timer = threading.Timer(.02, lambda: self.notifier.stop_path.write_text('stop'))
        timer.start()
        try:
            started = time.monotonic()
            self.assertEqual(self.notifier.poll(self.path), 0)
            self.assertLess(time.monotonic() - started, 1)
        finally:
            timer.join(timeout=1)
        self.assertEqual(self.notifier.last_poll_status['error_code'], 'SOURCE_POLL_STOP_REQUESTED')
        self.client.call.assert_not_called()

    def test_stop_before_poll_does_not_open_source_or_send(self):
        self.notifier.stop_path.write_text('stop')
        with patch.object(tg, 'open_source') as opener:
            self.assertEqual(self.notifier.poll(self.path), 0)
        opener.assert_not_called()
        self.client.call.assert_not_called()

    def test_interruption_cannot_be_swallowed_as_sqlite_validation_fallback(self):
        fallback = []
        def guarded_poll(path):
            db = tg.open_source(path)
            try:
                try:
                    db.execute(LONG_QUERY).fetchone()
                except sqlite3.Error:
                    fallback.append('partial validation')
                self.notifier.client.call('sendMessage', {})
                return 1
            finally:
                db.close()
        self.notifier._poll = guarded_poll
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(fallback, [])
        self.client.call.assert_not_called()

    def test_python_stage_cancellation_is_checked_after_policy_refresh(self):
        clock = [0.]
        self.notifier.poll_monotonic = lambda: clock[0]
        def refresh(*args):
            clock[0] = 1.
            return []
        self.notifier.policy = SimpleNamespace(refresh=refresh)
        def stage(path):
            db = tg.open_source(path)
            try:
                self.notifier.refresh_policy(db, 'fixture-source', 1801.)
                self.notifier.client.call('sendMessage', {})
                return 1
            finally:
                db.close()
        self.notifier._poll = stage
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.client.call.assert_not_called()

    def test_readonly_success_preserves_source_and_resets_clients_context(self):
        before = list(self.writer.iterdump())
        def stage(path):
            db = tg.open_source(path)
            try:
                self.assertEqual(db.execute('PRAGMA query_only').fetchone()[0], 1)
                db.execute('BEGIN')
                with self.assertRaises(sqlite3.OperationalError):
                    db.execute('DELETE FROM predictions')
                db.rollback()
                return 0
            finally:
                db.close()
        self.notifier._poll = stage
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.notifier.last_poll_status['state'], 'ready')
        self.assertEqual(list(self.writer.iterdump()), before)
        self.assertIs(self.notifier.client, self.client)
        self.assertIsNone(tg._SOURCE_POLL.get())

    def test_cached_multi_dispatcher_uses_fresh_context_budget_on_second_poll(self):
        clock = [0.]
        self.notifier.poll_monotonic = lambda: clock[0]
        self.notifier.multi_pair = True
        class CachedDispatcher:
            def __init__(self, owner):
                self.cached_client = owner.client
            def poll(self, path):
                self.cached_client.call('sendMessage', {})
                return 1
        with patch('signaldesk.multi_notifications.MultiDispatcher', CachedDispatcher):
            self.assertEqual(self.notifier.poll(self.path), 1)
            cached = self.notifier._multi_dispatcher
            clock[0] = 100.  # The first budget has long expired.
            self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertIs(self.notifier._multi_dispatcher, cached)
        self.assertEqual(self.client.call.call_count, 2)

    def test_next_poll_retries_with_a_fresh_budget_after_timeout(self):
        self.notifier._poll = self.heavy
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.notifier._poll = lambda path: 0
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.notifier.last_poll_status['state'], 'ready')

    def seed_signal(self):
        self.notifier.poll(self.path)  # Attach cursor before the fixture forecast.
        self.writer.execute("INSERT INTO predictions VALUES (1,'EURUSD_otc',?,1801,1861,1801,1.25,'call','PENDING')", (tg.MODEL,))
        self.writer.execute("INSERT INTO quotes VALUES ('EURUSD_otc',1801,'stream',1801)")
        self.writer.executemany("INSERT INTO bars VALUES ('EURUSD_otc',?)", [(1740-i*60,) for i in range(10)])
        self.writer.commit()

    def test_stop_during_started_http_keeps_acknowledged_intent_not_replayed(self):
        self.seed_signal()
        def acknowledge(*args):
            self.notifier.stop_path.write_text('stop')
            return {'message_id': 7}
        self.client.call.side_effect = acknowledge
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertEqual(self.store.db.execute('SELECT status,message_id FROM deliveries').fetchone(), ('SENT', 7))
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.client.call.call_count, 1)

    def test_stop_during_ambiguous_http_keeps_unknown_intent_not_replayed(self):
        self.seed_signal()
        def uncertain(*args):
            self.notifier.stop_path.write_text('stop')
            raise tg.TelegramError('TELEGRAM_TRANSPORT_ERROR', uncertain=True)
        self.client.call.side_effect = uncertain
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.store.db.execute('SELECT status FROM deliveries').fetchone()[0], 'UNKNOWN')
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.client.call.call_count, 1)

    def test_non_cancellation_schema_error_keeps_existing_failure_semantics(self):
        def stage(path):
            db = tg.open_source(path)
            try:
                db.execute('SELECT * FROM absent_table').fetchall()
            finally:
                db.close()
        self.notifier._poll = stage
        with self.assertRaises(sqlite3.OperationalError):
            self.notifier.poll(self.path)

    def test_invalid_budget_is_rejected(self):
        for value in (0, -1, 11, True, float('nan'), float('inf')):
            with self.subTest(value=value), self.assertRaises(ValueError):
                tg.Notifier(self.client, 123, self.store, source_poll_seconds=value)

    def test_real_module_entrypoint_shares_budget_and_error_identity_with_dispatcher(self):
        # A startup-only harness replaces canonical main with a local probe.
        # Before the CLI delegation fix, __main__.main bypasses that probe and
        # fails against the isolated empty settings directory. No network or
        # user credentials are available in either case.
        harness = self.root / 'entrypoint-harness'
        harness.mkdir()
        (harness / 'sitecustomize.py').write_text('''
import json, os, socket, urllib.request, warnings
from pathlib import Path
from unittest.mock import Mock, patch
warnings.filterwarnings('ignore', message=".*found in sys.modules.*", category=RuntimeWarning)
def forbidden(*args, **kwargs):
    raise AssertionError('Network is forbidden in the module-entrypoint test')
socket.create_connection = forbidden
urllib.request.OpenerDirector.open = forbidden
from signaldesk import telegram_notify as tg, multi_notifications as multi
def probe_main(argv=None):
    path = Path(os.environ['SIGNALDESK_TEST_SOURCE'])
    store = tg.DeliveryStore(path.parent.parent / 'probe-state', path)
    client = Mock()
    notifier = tg.Notifier(client, 123, store, multi_pair=True, source_poll_seconds=.02)
    def heavy(self, source):
        db = multi.tg.open_source(source)
        try:
            db.execute('BEGIN')
            db.execute('WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n) SELECT sum(x) FROM n').fetchone()
            raise AssertionError('Unbounded SQL escaped cancellation')
        finally:
            db.close()
    try:
        with patch.object(multi.MultiDispatcher, 'poll', heavy):
            result = notifier.poll(path)
        assert result == 0
        assert notifier.last_poll_status['error_code'] == 'SOURCE_POLL_BUDGET_EXCEEDED'
        assert client.call.call_count == 0
        assert multi.tg is tg
        assert multi.tg.TelegramError is tg.TelegramError
        try:
            raise tg.TelegramError('TEST_UNCERTAIN', uncertain=True)
        except multi.tg.TelegramError as error:
            assert error.uncertain
        print(json.dumps(dict(canonical_main=True, sql_cancelled=True, same_error_class=True)))
        return 0
    finally:
        store.close()
tg.main = probe_main
''', encoding='utf-8')
        env = dict(os.environ)
        env['PYTHONPATH'] = str(harness) + os.pathsep + str(Path(__file__).parents[1])
        env['PYTHONNOUSERSITE'] = '1'
        env['LOCALAPPDATA'] = str(self.root / 'isolated-local-data')
        env['XDG_DATA_HOME'] = str(self.root / 'isolated-local-data')
        env['SIGNALDESK_TEST_SOURCE'] = str(self.path)
        result = subprocess.run([sys.executable, '-B', '-X', 'utf8', '-m', 'signaldesk.telegram_notify'],
                                cwd=harness, env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertEqual(json.loads(result.stdout),
                         dict(canonical_main=True, sql_cancelled=True, same_error_class=True))


if __name__ == '__main__':
    unittest.main()

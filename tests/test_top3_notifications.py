"""Real selection + notifier over synthetic WAL; every Telegram call is fake."""
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch

from signaldesk import telegram_notify as tg
from signaldesk.signal_selection import Notice, SelectionPolicy


SCHEMA = '''
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,
 due REAL,entry_ts REAL,entry REAL,direction TEXT,status TEXT,exit REAL,outcome TEXT);
CREATE TABLE quotes(asset TEXT,ts REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
CREATE TABLE bars(asset TEXT,minute INTEGER,PRIMARY KEY(asset,minute));
CREATE TABLE market_assets(asset TEXT PRIMARY KEY,payout REAL,available INTEGER,
 time60 INTEGER,updated REAL,connection_epoch REAL);
CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
'''
PAIRS = ('EURUSD', 'GBPUSD', 'USDJPY', 'AUDUSD')
ASSETS = PAIRS + ('AMAZON', 'BTCUSD')


class TopThreeNotificationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.path = self.root / 'source' / 'analysis.sqlite3'
        self.path.parent.mkdir()
        self.writer = sqlite3.connect(self.path)
        self.addCleanup(self.writer.close)
        self.writer.execute('PRAGMA journal_mode=WAL')
        self.writer.executescript(SCHEMA)
        self.now = 10000.0
        self.on_sleep = None
        self.signal_client = Mock()
        self.signal_client.call.return_value = {'message_id': 101}
        self.control_client = Mock()
        self.control_client.call.return_value = {'message_id': 102}
        for index, asset in enumerate(ASSETS):
            self.writer.execute('INSERT INTO market_assets VALUES (?,95,1,1,100,100)', (asset,))
            for sample in range(30):
                created = self.now-61-sample*60
                self.writer.execute('''INSERT INTO predictions
                    (asset,model,created,due,entry_ts,entry,direction,status,outcome)
                    VALUES (?,?,?,?,?,1.25,'call','CLOSED',?)''',
                    (asset, tg.MODEL, created, created+60, created,
                     'WIN' if sample < 30-index else 'LOSS'))
        self.fresh_market()
        self.make_notifier()

    def sleep(self, seconds):
        self.now += seconds
        if self.on_sleep:
            callback, self.on_sleep = self.on_sleep, None
            callback()

    def make_notifier(self):
        self.store = tg.DeliveryStore(self.root / 'delivery', self.path)
        self.addCleanup(self.store.close)
        # These fixtures retain the deliberate immediate-stop transport cases.
        # Default finishing grace is exercised in test_finishing_notifications.
        self.policy = SelectionPolicy(self.store.db, grace_seconds=0)
        self.notifier = tg.Notifier(self.signal_client, 123, self.store,
            clock=lambda: self.now, sleeper=self.sleep, policy=self.policy,
            control_client=self.control_client)

    def restart(self):
        self.store.close()
        self.make_notifier()

    def fresh_market(self):
        previous_minute = int(self.now//60)*60-60
        for asset in ASSETS:
            self.writer.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?)',
                                (asset, self.now, 'stream', self.now))
            self.writer.executemany('INSERT OR IGNORE INTO bars VALUES (?,?)',
                [(asset, previous_minute-index*60) for index in range(10)])
        self.writer.commit()

    def signals(self, assets=ASSETS):
        self.fresh_market()
        for asset in assets:
            self.writer.execute('''INSERT INTO predictions
                (asset,model,created,due,entry_ts,entry,direction,status)
                VALUES (?,?,?,?,?,1.25,'call','PENDING')''',
                (asset, tg.MODEL, self.now, self.now+60, self.now))
        self.writer.commit()

    def drop(self, asset='EURUSD', payout=94.999):
        with self.writer:
            self.writer.execute('UPDATE market_assets SET payout=?,updated=? WHERE asset=?',
                                (payout, self.now, asset))
            self.writer.execute('INSERT INTO asset_payout_events VALUES (?,?,?,1,1)',
                                (asset, self.now, payout))

    def start(self):
        self.assertEqual(self.notifier.poll(self.path), 0)
        return max(slot['activation_at'] for slot in self.policy.snapshot(self.now)['slots'].values())

    def statuses(self):
        return self.store.db.execute('SELECT status FROM notice_dispatch ORDER BY rowid').fetchall()

    def test_three_plans_batched_then_only_best_currency_after_full_warning_wait(self):
        activation = self.start()
        self.assertEqual(self.control_client.call.call_count, 1)
        notice_text = self.control_client.call.call_args.args[1]['text']
        self.assertEqual(notice_text.count('🔵'), 3)
        for asset in PAIRS[:3]:
            self.assertIn(tg.asset_label(asset), notice_text)
        self.assertNotIn(tg.asset_label('AUDUSD'), notice_text)
        self.assertEqual(self.statuses(), [('SENT',)]*3)
        self.signal_client.call.assert_not_called()
        self.assertGreaterEqual(activation-self.now, 300)

        self.now = activation-0.01
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.signal_client.call.assert_not_called()
        self.now = activation
        self.signals(assets=reversed(ASSETS))
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertEqual(self.signal_client.call.call_count, 1)
        text = self.signal_client.call.call_args.args[1]['text']
        self.assertIn(tg.asset_label('EURUSD'), text)
        for asset in ASSETS[1:]:
            self.assertNotIn(tg.asset_label(asset), text)
        self.assertIn('Выплата 95%', text)
        self.assertIn('30/30', text)
        self.assertEqual(len(self.policy.active(self.now)), 3)
        sent_ids = self.store.db.execute("SELECT ids FROM deliveries WHERE status='SENT'").fetchone()[0]
        self.assertEqual(len(json.loads(sent_ids)), 1)
        self.assertEqual(self.store.db.execute('SELECT last_id FROM cursors').fetchone()[0],
                         self.writer.execute('SELECT MAX(id) FROM predictions').fetchone()[0])

    def test_drop_after_scan_but_before_http_removes_only_affected_signal(self):
        self.now = self.start()
        self.signals()
        # The notifier waits after claiming the batch and then must read the
        # source again. A concurrent WAL commit becomes visible at that boundary.
        self.notifier.next_send = self.now+1
        self.on_sleep = self.drop
        self.assertEqual(self.notifier.poll(self.path), 1)
        text = self.signal_client.call.call_args.args[1]['text']
        self.assertNotIn(tg.asset_label('EURUSD'), text)
        self.assertIn(tg.asset_label('GBPUSD'), text)
        self.assertNotIn(tg.asset_label('USDJPY'), text)
        self.assertNotIn(tg.asset_label('AUDUSD'), text)
        self.assertIn('EURUSD', self.policy.snapshot(self.now)['banned'])
        self.assertEqual(set(self.policy.active(self.now)), {'GBPUSD', 'USDJPY'})
        sent_ids = self.store.db.execute("SELECT ids FROM deliveries WHERE status='SENT'").fetchone()[0]
        self.assertEqual(len(json.loads(sent_ids)), 1)

    def test_unknown_warning_is_never_confirmed_or_repeated_after_restart(self):
        self.control_client.call.side_effect = tg.TelegramError('TELEGRAM_TRANSPORT_ERROR', uncertain=True)
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.statuses(), [('UNKNOWN',)]*3)
        self.assertEqual(self.policy.active(self.now+100000), {})
        self.restart()
        self.control_client.call.side_effect = None
        self.now += 1000
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.control_client.call.call_count, 1)
        self.assertEqual(self.policy.active(self.now+100000), {})
        self.signal_client.call.assert_not_called()

    def test_known_rate_limit_retries_and_wait_begins_after_later_ack(self):
        self.control_client.call.side_effect = tg.TelegramError('TELEGRAM_HTTP_429', retry_after=20)
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.statuses(), [('RETRY',)]*3)
        self.assertEqual(self.policy.active(self.now+100000), {})
        self.now += 19
        self.notifier.poll(self.path)
        self.assertEqual(self.control_client.call.call_count, 1)

        self.now += 1
        def delayed_ack(*_args):
            self.now += 7
            return {'message_id': 103}
        self.control_client.call.side_effect = delayed_ack
        self.assertEqual(self.notifier.poll(self.path), 0)
        ack_at = self.now
        self.assertEqual(self.control_client.call.call_count, 2)
        self.assertEqual(self.statuses(), [('SENT',)]*3)
        activation = math.ceil((ack_at+300)/60)*60
        self.assertEqual(self.policy.active(activation-0.01), {})
        self.assertEqual(len(self.policy.active(activation)), 3)
        self.assertEqual(self.store.db.execute('SELECT DISTINCT sent_at FROM notice_dispatch').fetchall(), [(ack_at,)])
        self.now = activation
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)

    def test_restart_recovers_success_recorded_before_policy_ack_without_resending(self):
        with patch.object(self.policy, 'confirm_notice', side_effect=RuntimeError('synthetic crash')):
            with self.assertRaisesRegex(RuntimeError, 'synthetic crash'):
                self.notifier.poll(self.path)
        original_ack = self.now
        self.assertEqual(self.statuses(), [('SENT',)]*3)
        self.assertEqual(self.policy.active(self.now+100000), {})
        self.restart()
        self.now += 100
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.control_client.call.call_count, 1)
        activation = math.ceil((original_ack+300)/60)*60
        self.assertEqual(self.policy.active(activation-0.01), {})
        self.assertEqual(len(self.policy.active(activation)), 3)
        self.assertTrue(all(slot['activation_at'] == activation for slot in self.policy.snapshot(self.now)['slots'].values()))

    def test_cancelled_plan_cannot_be_revived_by_late_successful_warning_response(self):
        cancelled = []
        def cancel_while_http_is_in_flight(*_args):
            cancelled.append(next(slot['notice_id'] for slot in self.policy.snapshot(self.now)['slots'].values()
                                  if slot['asset'] == 'EURUSD'))
            self.drop()
            # Model another reconciliation running while a slow HTTP response
            # is outstanding; its durable cancellation must win over the ACK.
            source = hashlib.sha256(str(self.path.resolve()).encode('utf-8')).hexdigest()
            db = tg.open_source(self.path)
            try:
                self.notifier.refresh_policy(db, source, self.now)
            finally:
                db.close()
            self.now += 1
            return {'message_id': 104}
        self.control_client.call.side_effect = cancel_while_http_is_in_flight
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertFalse(self.policy.confirm_notice(cancelled[0], self.now))
        self.assertNotIn('EURUSD', self.policy.active(self.now+10000))
        self.assertIn('EURUSD', self.policy.snapshot(self.now)['banned'])
        self.assertEqual(self.store.db.execute('SELECT status FROM selection_notices WHERE id=?',
                         (cancelled[0],)).fetchone(), ('CANCELLED',))
        self.assertEqual(set(self.policy.active(self.now+10000)), {'GBPUSD', 'USDJPY'})

    def test_long_warning_queue_rate_limit_keeps_polling_without_sleeping_or_claiming_next_chunk(self):
        # A stop+replacement backlog can exceed one Telegram message. A long
        # retry interval must not stall source reconciliation for the next day.
        notices = [Notice(f'long-{index}', 'planned', f'План {index}: ' + 'x'*1100, {})
                   for index in range(6)]
        fake_policy = Mock()
        fake_policy.refresh.return_value = notices
        fake_policy.pending_notices.return_value = notices
        fake_policy.active.return_value = {}
        self.notifier.policy = fake_policy
        self.notifier.sleep = Mock(side_effect=AssertionError('poll must remain responsive'))
        self.control_client.call.side_effect = tg.TelegramError('TELEGRAM_HTTP_429', retry_after=86400)
        first_poll_at = self.now

        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.now, first_poll_at)
        self.notifier.sleep.assert_not_called()
        self.assertEqual(self.control_client.call.call_count, 1)
        first_text = self.control_client.call.call_args.args[1]['text']
        self.assertIn('План 0:', first_text)
        self.assertIn('План 2:', first_text)
        self.assertNotIn('План 3:', first_text)
        self.assertEqual(self.store.db.execute('SELECT id,status,retry_at FROM notice_dispatch ORDER BY rowid').fetchall(),
                         [(f'long-{index}', 'RETRY', first_poll_at+86400) for index in range(3)])
        fake_policy.confirm_notice.assert_not_called()
        refreshes_after_first_poll = fake_policy.refresh.call_count

        self.now += 1
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertGreaterEqual(fake_policy.refresh.call_count, 2)
        self.assertGreater(fake_policy.refresh.call_count, refreshes_after_first_poll)
        self.assertEqual(self.now, first_poll_at+1)
        self.assertEqual(self.control_client.call.call_count, 1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM notice_dispatch').fetchone()[0], 3)
        self.notifier.sleep.assert_not_called()

    def test_new_predictions_same_minute_are_skipped_and_all_scan_ids_advance(self):
        self.now = self.start()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)

        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)
        self.assertEqual(self.store.db.execute('SELECT last_id FROM cursors').fetchone()[0],
                         self.writer.execute('SELECT MAX(id) FROM predictions').fetchone()[0])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM forecast_minutes').fetchone()[0], 1)

    def test_restart_does_not_allow_another_pair_in_the_same_minute(self):
        self.now = self.start()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)

        self.restart()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)
        self.assertEqual(len(self.policy.active(self.now)), 3)

    def test_reconnect_does_not_reopen_the_same_forecast_minute(self):
        self.now = self.start()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        activation_times = {asset: item['activation_at'] for asset, item in self.policy.active(self.now).items()}

        self.now += 2
        with self.writer:
            self.writer.execute('UPDATE market_assets SET updated=?,connection_epoch=?', (self.now, self.now))
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)
        self.assertEqual(self.control_client.call.call_count, 1)
        self.assertEqual({asset: item['activation_at'] for asset, item in self.policy.active(self.now).items()},
                         activation_times)

    def test_next_calendar_minute_can_send_less_than_sixty_seconds_later(self):
        self.now = self.start()+59
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        first_sent_at = self.now

        self.now += 1
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertLess(self.now-first_sent_at, 60)
        self.assertEqual(self.signal_client.call.call_count, 2)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM forecast_minutes').fetchone()[0], 2)

    def test_wait_across_boundary_reserves_the_request_minute(self):
        self.now = self.start()+59
        self.signals()
        self.notifier.next_send = self.now+1
        self.assertEqual(self.notifier.poll(self.path), 1)
        request_minute = int(self.now//60)
        self.assertEqual(self.store.db.execute('SELECT minute FROM forecast_minutes').fetchall(),
                         [(request_minute,)])

        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)

    def test_minute_changes_while_claiming_are_skipped_before_http(self):
        self.now = self.start()+59.9
        self.signals()
        reserved_minute = int(self.now//60)
        original_claim = self.store.claim_forecast_minute

        def claim_with_boundary_crossing(key, now):
            claimed = original_claim(key, now)
            self.now += 0.2
            return claimed

        with patch.object(self.store, 'claim_forecast_minute', side_effect=claim_with_boundary_crossing):
            self.assertEqual(self.notifier.poll(self.path), 0)
        self.signal_client.call.assert_not_called()
        self.assertEqual(self.store.db.execute('SELECT minute FROM forecast_minutes').fetchall(),
                         [(reserved_minute,)])

        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertEqual(self.signal_client.call.call_count, 1)

    def test_boundary_crossed_in_final_market_read_is_checked_before_request(self):
        self.now = self.start()+59.9
        self.signals()
        reserved_minute = int(self.now//60)
        claimed = False
        crossed_boundary = False
        original_claim = self.store.claim_forecast_minute
        original_fresh = tg.fresh_market

        def claim(key, now):
            nonlocal claimed
            result = original_claim(key, now)
            claimed = True
            return result

        def final_market_read(*args):
            nonlocal crossed_boundary
            # Final source reads can outlast the post-commit clock check.
            if claimed and not crossed_boundary:
                self.now += 0.2
                crossed_boundary = True
            return original_fresh(*args)

        with patch.object(self.store, 'claim_forecast_minute', side_effect=claim), \
                patch.object(tg, 'fresh_market', side_effect=final_market_read):
            self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertTrue(crossed_boundary)
        self.signal_client.call.assert_not_called()
        self.assertEqual(self.store.db.execute('SELECT minute FROM forecast_minutes').fetchall(),
                         [(reserved_minute,)])

        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)

    def assert_failed_forecast_uses_minute_after_restart(self, error, expected_status):
        self.now = self.start()
        self.signals()
        self.signal_client.call.side_effect = error
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)
        self.assertEqual(self.store.db.execute('SELECT status FROM deliveries ORDER BY rowid LIMIT 1').fetchone(),
                         (expected_status,))

        self.restart()
        self.signal_client.call.side_effect = None
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM forecast_minutes').fetchone()[0], 1)

    def test_unknown_forecast_outcome_consumes_minute_after_restart(self):
        self.assert_failed_forecast_uses_minute_after_restart(
            tg.TelegramError('TELEGRAM_TRANSPORT_ERROR', uncertain=True), 'UNKNOWN')

    def test_rejected_forecast_is_not_retried_or_replaced_in_the_same_minute(self):
        self.assert_failed_forecast_uses_minute_after_restart(
            tg.TelegramError('TELEGRAM_HTTP_429', retry_after=1), 'REJECTED')

    def test_control_notices_do_not_consume_the_forecast_minute(self):
        self.now = self.start()
        # A real policy stop notice is delivered before the first forecast in
        # this minute; the two remaining watched pairs are still eligible.
        self.drop()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertEqual(self.control_client.call.call_count, 2)
        self.assertEqual(self.signal_client.call.call_count, 1)
        text = self.signal_client.call.call_args.args[1]['text']
        self.assertIn(tg.asset_label('GBPUSD'), text)
        self.assertNotIn(tg.asset_label('EURUSD'), text)
        self.assertNotIn(tg.asset_label('USDJPY'), text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM forecast_minutes').fetchone()[0], 1)

        self.now += 2
        self.drop('GBPUSD')
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.control_client.call.call_count, 3)
        self.assertEqual(self.signal_client.call.call_count, 1)

    def test_fresh_prediction_created_before_series_activation_is_not_delivered_after_activation(self):
        activation = self.start()
        self.now = activation+1
        created = activation-2
        self.fresh_market()
        previous_minute = int(created//60)*60-60
        with self.writer:
            self.writer.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?)',
                                ('EURUSD', created, 'stream', self.now))
            self.writer.executemany('INSERT OR IGNORE INTO bars VALUES (?,?)',
                [('EURUSD', previous_minute-index*60) for index in range(10)])
            self.writer.execute('''INSERT INTO predictions
                (asset,model,created,due,entry_ts,entry,direction,status)
                VALUES ('EURUSD',?,?,?,?,1.25,'call','PENDING')''',
                (tg.MODEL, created, created+60, created))
        # Establish that ordinary quote/age/horizon checks accept this row;
        # its creation before the series start is the reason it must be skipped.
        db = tg.open_source(self.path)
        try:
            self.assertTrue(tg.fresh_market(db, 'EURUSD', created, created, self.now))
            _, otherwise_usable = tg.read_signals(db, 0, self.now, {'EURUSD'})
            self.assertEqual(len(otherwise_usable), 1)
        finally:
            db.close()
        self.assertIn('EURUSD', self.policy.active(self.now))
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.signal_client.call.assert_not_called()
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0], 0)


if __name__ == '__main__':
    unittest.main()

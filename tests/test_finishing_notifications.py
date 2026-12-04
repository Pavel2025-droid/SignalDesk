"""Default five-minute finishing grace over synthetic WAL and fake Telegram."""
import math
import unittest
from unittest.mock import patch

from signaldesk import telegram_notify as tg
from signaldesk.signal_selection import SelectionPolicy
from tests import test_top3_notifications as fixtures


class FinishingNotificationTests(unittest.TestCase):
    setUp = fixtures.TopThreeNotificationTests.setUp
    sleep = fixtures.TopThreeNotificationTests.sleep
    restart = fixtures.TopThreeNotificationTests.restart
    fresh_market = fixtures.TopThreeNotificationTests.fresh_market
    signals = fixtures.TopThreeNotificationTests.signals
    start = fixtures.TopThreeNotificationTests.start

    def make_notifier(self):
        self.store = tg.DeliveryStore(self.root / 'delivery', self.path)
        self.addCleanup(self.store.close)
        # Omit grace_seconds: these integrations verify the production default.
        self.policy = SelectionPolicy(self.store.db, grace_seconds=300)
        self.notifier = tg.Notifier(self.signal_client, 123, self.store,
            clock=lambda: self.now, sleeper=self.sleep, policy=self.policy,
            control_client=self.control_client)

    def drop(self, *args, **kwargs):
        self.fresh_market()
        fixtures.TopThreeNotificationTests.drop(self, *args, **kwargs)

    def record(self, asset):
        snapshot = self.policy.snapshot(self.now)
        records = list(snapshot['slots'].values()) + list(snapshot['replacements'].values())
        return next(item for item in records if item['asset'] == asset)

    def test_compact_plans_show_current_bar_direction_and_five_minute_wait(self):
        previous_minute = int(self.now//60)*60-60
        with self.writer:
            self.writer.execute('ALTER TABLE bars ADD COLUMN c REAL')
            self.writer.execute('UPDATE bars SET c=CASE WHEN minute>=? THEN 2 ELSE 1 END',
                                (previous_minute-120,))
        self.start()
        text = self.control_client.call.call_args.args[1]['text']
        self.assertEqual(text.count('🔵'), 3)
        self.assertEqual(text.count('↑'), 3)
        self.assertIn('5 мин', text)
        for asset in fixtures.PAIRS[:3]:
            self.assertIn(tg.asset_label(asset), text)
        self.assertLess(len(text), 700)
        self.signal_client.call.assert_not_called()

    def test_below_minimum_finishing_pair_has_priority_and_keeps_minute_cap_after_restart(self):
        self.now = self.start()
        dropped_at = self.now
        self.drop('GBPUSD', payout=91)
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        finishing = self.policy.active(self.now)['GBPUSD']
        self.assertEqual(finishing['phase'], 'finishing')
        self.assertEqual(finishing['finish_until'], dropped_at+300)
        self.assertTrue(self.policy.signal_allowed('GBPUSD', self.now))
        text = self.signal_client.call.call_args.args[1]['text']
        self.assertIn(tg.asset_label('GBPUSD'), text)
        self.assertIn('Выплата 91%', text)
        self.assertNotIn(tg.asset_label('EURUSD'), text)
        notice = self.control_client.call.call_args.args[1]['text']
        self.assertIn('🔵', notice)
        self.assertIn('5 мин', notice)
        self.assertIn(tg.asset_label('GBPUSD'), notice)
        self.assertLess(len(notice), 1000)

        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.restart()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.policy.active(self.now)['GBPUSD']['finish_until'], dropped_at+300)
        self.assertEqual(self.signal_client.call.call_count, 1)

        self.now = (int(self.now//60)+1)*60
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertIn(tg.asset_label('GBPUSD'), self.signal_client.call.call_args.args[1]['text'])
        self.assertEqual(self.signal_client.call.call_count, 2)

    def test_earliest_finishing_deadline_wins_over_other_finishing_pair_quality(self):
        self.now = self.start()+10
        self.drop('USDJPY', payout=91)
        self.assertEqual(self.notifier.poll(self.path), 0)
        first_deadline = self.policy.active(self.now)['USDJPY']['finish_until']

        self.now += 10
        self.drop('GBPUSD', payout=91)
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertLess(first_deadline, self.policy.active(self.now)['GBPUSD']['finish_until'])
        text = self.signal_client.call.call_args.args[1]['text']
        self.assertIn(tg.asset_label('USDJPY'), text)
        self.assertNotIn(tg.asset_label('GBPUSD'), text)
        self.assertNotIn(tg.asset_label('EURUSD'), text)

    def test_exact_finishing_deadline_closes_old_pair_and_sends_another_active_pair(self):
        self.now = self.start()
        self.drop('GBPUSD', payout=91)
        self.assertEqual(self.notifier.poll(self.path), 0)
        deadline = self.policy.active(self.now)['GBPUSD']['finish_until']
        self.assertFalse(self.policy.signal_allowed('GBPUSD', deadline))

        self.now = deadline
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 1)
        text = self.signal_client.call.call_args.args[1]['text']
        self.assertIn(tg.asset_label('EURUSD'), text)
        self.assertNotIn(tg.asset_label('GBPUSD'), text)
        self.assertNotIn('GBPUSD', self.policy.active(self.now))
        notice = self.control_client.call.call_args.args[1]['text']
        self.assertIn('🟡', notice)
        self.assertIn(tg.asset_label('GBPUSD'), notice)

    def test_replacement_waits_for_old_close_and_a_full_wait_after_late_warning_ack(self):
        self.now = self.start()
        dropped_at = self.now
        self.drop('GBPUSD', payout=91)
        self.control_client.call.side_effect = tg.TelegramError('TELEGRAM_HTTP_429', retry_after=310)
        self.assertEqual(self.notifier.poll(self.path), 0)
        deadline = self.policy.active(self.now)['GBPUSD']['finish_until']
        self.assertIsNone(self.record('AUDUSD')['activation_at'])

        self.now = dropped_at+100
        self.signals(assets=('AUDUSD',))
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertIn('GBPUSD', self.policy.active(self.now))
        self.assertNotIn('AUDUSD', self.policy.active(self.now))

        self.now = deadline
        self.signals(assets=('AUDUSD',))
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertNotIn('GBPUSD', self.policy.active(self.now))
        self.assertNotIn('AUDUSD', self.policy.active(self.now))
        self.assertIsNone(self.record('AUDUSD')['activation_at'])

        self.now = dropped_at+310
        self.control_client.call.side_effect = None
        self.signals(assets=('AUDUSD',))
        self.assertEqual(self.notifier.poll(self.path), 0)
        acknowledged_at = self.now
        activation = self.record('AUDUSD')['activation_at']
        self.assertEqual(activation, math.ceil((acknowledged_at+300)/60)*60)

        self.now = activation-0.01
        self.signals(assets=('AUDUSD',))
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.signal_client.call.assert_not_called()
        self.now = activation
        self.signals(assets=('AUDUSD',))
        self.assertEqual(self.notifier.poll(self.path), 1)
        self.assertIn(tg.asset_label('AUDUSD'), self.signal_client.call.call_args.args[1]['text'])

    def assert_expiry_during_final_work_blocks_http(self, stage):
        # An off-minute deadline isolates the finishing gate from the calendar
        # minute gate: the final work crosses expiry within one calendar minute.
        self.now = self.start()+10
        self.drop('GBPUSD', payout=91)
        self.assertEqual(self.notifier.poll(self.path), 0)
        deadline = self.policy.active(self.now)['GBPUSD']['finish_until']
        self.now = deadline-0.1
        self.signals(assets=('GBPUSD',))
        original_minute = int(self.now//60)
        claimed = False
        expired = False
        original_claim = self.store.claim_forecast_minute
        original_fresh = tg.fresh_market
        original_trim = self.store.trim_claim

        def claim(key, now):
            nonlocal claimed
            result = original_claim(key, now)
            claimed = True
            return result

        def final_market_read(*args):
            nonlocal expired
            if stage == 'source' and claimed and not expired:
                self.now += 0.2
                expired = True
            return original_fresh(*args)

        def final_delivery_write(*args):
            nonlocal expired
            result = original_trim(*args)
            if stage == 'delivery':
                self.now += 0.2
                expired = True
            return result

        with patch.object(self.store, 'claim_forecast_minute', side_effect=claim), \
                patch.object(tg, 'fresh_market', side_effect=final_market_read), \
                patch.object(self.store, 'trim_claim', side_effect=final_delivery_write):
            self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertTrue(expired)
        self.assertEqual(int(self.now//60), original_minute)
        self.assertFalse(self.policy.signal_allowed('GBPUSD', self.now))
        self.signal_client.call.assert_not_called()

    def test_finishing_deadline_crossed_during_final_source_read_blocks_http(self):
        self.assert_expiry_during_final_work_blocks_http('source')

    def test_finishing_deadline_crossed_during_final_delivery_commit_blocks_http(self):
        self.assert_expiry_during_final_work_blocks_http('delivery')


if __name__ == '__main__':
    unittest.main()

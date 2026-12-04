"""Production multi-pair delivery over synthetic WAL and fake Telegram only."""
import unittest
from unittest.mock import patch

from signaldesk import telegram_notify as tg
from signaldesk.delivery_limits import MultiPairLimiter
from signaldesk.signal_selection import SelectionPolicy
from tests import test_top3_notifications as fixtures


class MultiPairNotificationTests(unittest.TestCase):
    sleep = fixtures.TopThreeNotificationTests.sleep
    restart = fixtures.TopThreeNotificationTests.restart
    signals = fixtures.TopThreeNotificationTests.signals
    start = fixtures.TopThreeNotificationTests.start

    def setUp(self):
        self.full_bars = False
        fixtures.TopThreeNotificationTests.setUp(self)
        for column in ('o REAL', 'h REAL', 'l REAL', 'c REAL',
                       'first_ts REAL', 'last_ts REAL', 'n INTEGER'):
            self.writer.execute('ALTER TABLE bars ADD COLUMN ' + column)
        self.writer.commit()
        self.full_bars = True
        self.now = 10020.0  # A calendar-minute boundary, just after a closed bar.
        self.fresh_market()

    def make_notifier(self):
        self.store = tg.DeliveryStore(self.root / 'delivery', self.path)
        self.addCleanup(self.store.close)
        self.policy = SelectionPolicy(self.store.db)
        self.notifier = tg.Notifier(self.signal_client, 123, self.store,
            clock=lambda: self.now, sleeper=self.sleep, policy=self.policy,
            control_client=self.control_client, multi_pair=True)

    def fresh_market(self):
        previous_minute = int(self.now//60)*60-60
        for asset in fixtures.ASSETS:
            self.writer.execute('''INSERT OR REPLACE INTO quotes(asset,ts,kind,received)
                VALUES (?,?,?,?)''', (asset, self.now, 'stream', self.now))
            self.writer.executemany('INSERT OR IGNORE INTO bars(asset,minute) VALUES (?,?)',
                [(asset, previous_minute-index*60) for index in range(10)])
        self.writer.commit()
        if self.full_bars:
            with self.writer:
                self.writer.execute('''UPDATE bars SET o=1.25,h=1.251,l=1.249,c=1.25,
                    first_ts=minute+1,last_ts=minute+59,n=2 WHERE o IS NULL''')

    def drop(self, asset='GBPUSD', payout=91):
        self.fresh_market()
        fixtures.TopThreeNotificationTests.drop(self, asset, payout=payout)

    def spike(self, asset='AUDUSD', span=0.201, complete=True):
        self.fresh_market()
        minute = int(self.now//60)*60-60
        with self.writer:
            self.writer.execute('''UPDATE bars SET o=1.25,l=1.25,h=?,c=?,
                first_ts=?,last_ts=?,n=2 WHERE asset=? AND minute=?''',
                (1.25+span, 1.25+span, minute+1, minute+(59 if complete else 20), asset, minute))

    def live_spike(self, asset='AUDUSD', span=0.201):
        self.fresh_market()
        minute = int(self.now//60)*60
        with self.writer:
            self.writer.execute('''INSERT OR IGNORE INTO market_assets
                (asset,payout,available,time60,updated,connection_epoch) VALUES (?,95,1,1,?,100)''',
                (asset, self.now))
            self.writer.execute('''INSERT OR REPLACE INTO quotes(asset,ts,kind,received)
                VALUES (?,?,'stream',?)''', (asset, self.now, self.now))
            self.writer.execute('''INSERT OR REPLACE INTO bars
                (asset,minute,o,h,l,c,first_ts,last_ts,n) VALUES (?,?,1.25,?,1.25,?,?,?,2)''',
                (asset, minute, 1.25+span, 1.25+span, minute, self.now))

    def assert_body_assets(self, text, assets):
        for asset in fixtures.ASSETS:
            if asset in assets:
                self.assertIn(tg.asset_label(asset), text)
            else:
                self.assertNotIn(tg.asset_label(asset), text)

    def test_three_normal_pairs_activate_after_ack_and_share_one_compact_message(self):
        announced_at = self.now
        activation = self.start()
        self.assertEqual(activation, announced_at)
        announcement = self.control_client.call.call_args.args[1]['text']
        self.assertIn('Добавлена сейчас', announcement)
        self.assertNotIn('через ≥5 мин', announcement)
        self.assertEqual(set(self.policy.active(self.now)), set(fixtures.PAIRS[:3]))
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 3)
        self.assertEqual(self.signal_client.call.call_count, 1)
        text = self.signal_client.call.call_args.args[1]['text']
        self.assert_body_assets(text, fixtures.PAIRS[:3])
        blocks = text.split('\n\n')
        self.assertEqual(len(blocks), 3)
        self.assertEqual([len(block.splitlines()) for block in blocks], [3, 3, 3])
        for block in blocks:
            self.assertIn('Выплата 95%', block)
            self.assertIn('история ', block)

    def test_each_pair_is_once_per_minute_across_restart_and_next_minute_all_three_resume(self):
        self.now = self.start()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 3)
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.restart()
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)

        self.now = (int(self.now//60)+1)*60
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 3)
        self.assertEqual(self.signal_client.call.call_count, 2)

    def test_replacement_starts_immediately_and_old_pair_closes_after_five_delivered_forecasts(self):
        self.now = self.start()
        self.drop()
        self.assertEqual(self.notifier.poll(self.path), 0)
        for index in range(5):
            if index:
                # A long pause must not replace the five-signal completion count
                # with a wall-clock five-minute deadline.
                self.now = (int(self.now//60)+(10 if index == 1 else 1))*60
            self.signals()
            self.assertEqual(self.notifier.poll(self.path), 4)
            self.assert_body_assets(self.signal_client.call.call_args.args[1]['text'], fixtures.PAIRS)
            active = self.policy.active(self.now)
            self.assertEqual(sum(item['phase'] == 'active' for item in active.values()), 3)
            if index < 4:
                self.assertEqual(active['GBPUSD']['completion_remaining'], 4-index)

        self.assertNotIn('GBPUSD', self.policy.active(self.now))
        self.now += 2
        self.notifier.poll(self.path)
        notices = '\n'.join(call.args[1]['text'] for call in self.control_client.call.call_args_list)
        self.assertIn('🟡', notices)
        self.assertIn(tg.asset_label('GBPUSD'), notices)
        self.now = (int(self.now//60)+1)*60
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 3)
        self.assert_body_assets(self.signal_client.call.call_args.args[1]['text'], ('EURUSD', 'USDJPY', 'AUDUSD'))

    def test_rejection_does_not_count_but_unknown_counts_one_and_neither_replays(self):
        self.now = self.start()
        self.drop()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.signals()
        self.signal_client.call.side_effect = tg.TelegramError('TELEGRAM_HTTP_429', retry_after=1)
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.policy.active(self.now)['GBPUSD']['completion_remaining'], 5)
        self.restart()
        self.signal_client.call.side_effect = None
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.signal_client.call.call_count, 1)

        self.now = (int(self.now//60)+1)*60
        self.signals()
        self.signal_client.call.side_effect = tg.TelegramError('TELEGRAM_TRANSPORT_ERROR', uncertain=True)
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.policy.active(self.now)['GBPUSD']['completion_remaining'], 4)
        self.restart()
        self.signal_client.call.side_effect = None
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 0)
        self.assertEqual(self.policy.active(self.now)['GBPUSD']['completion_remaining'], 4)
        self.assertEqual(self.signal_client.call.call_count, 2)

        self.now = (int(self.now//60)+1)*60
        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 4)
        self.assertEqual(self.policy.active(self.now)['GBPUSD']['completion_remaining'], 3)

    def test_outside_urgent_pair_is_sent_first_without_duplicating_a_spiking_normal_pair(self):
        self.now = self.start()
        self.spike('EURUSD')
        self.spike('AUDUSD')
        self.signals()
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 2)
        urgent, ordinary = [call.args[1]['text'] for call in self.signal_client.call.call_args_list]
        self.assert_body_assets(urgent, ('AUDUSD',))
        self.assert_body_assets(ordinary, fixtures.PAIRS[:3])
        self.assertEqual((urgent+'\n'+ordinary).count(tg.asset_label('EURUSD')), 1)
        self.signals()
        self.notifier.poll(self.path)
        self.restart()
        self.signals()
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 2)

    def test_urgent_observation_without_prediction_does_not_invent_a_forecast(self):
        self.now = self.start()
        self.spike('AUDUSD')
        self.signals(assets=fixtures.PAIRS[:3])
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 2)
        urgent, ordinary = [call.args[1]['text'] for call in self.signal_client.call.call_args_list]
        self.assert_body_assets(urgent, ('AUDUSD',))
        self.assertIn('Прогноз не сформирован', urgent)
        self.assertNotIn('ВВЕРХ', urgent)
        self.assertNotIn('ВНИЗ', urgent)
        self.assert_body_assets(ordinary, fixtures.PAIRS[:3])

    def test_forming_spike_midminute_is_observed_once_across_restart_and_bar_close(self):
        self.now = self.start()+25
        minute = int(self.now//60)*60
        self.live_spike()
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 1)
        text = self.signal_client.call.call_args.args[1]['text']
        self.assert_body_assets(text, ('AUDUSD',))
        self.assertIn('Прогноз не сформирован', text)
        self.assertNotIn('ВВЕРХ', text)
        self.assertNotIn('ВНИЗ', text)

        self.live_spike()
        self.notifier.poll(self.path)
        self.restart()
        self.live_spike()
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 1)

        with self.writer:
            self.writer.execute('UPDATE bars SET last_ts=?,n=3 WHERE asset=? AND minute=?',
                                (minute+59, 'AUDUSD', minute))
        self.now = minute+60
        self.fresh_market()
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 1)

    def test_reported_previous_bar_cannot_hide_another_assets_new_forming_spike(self):
        self.now = self.start()+25
        previous_minute = int(self.now//60)*60
        self.live_spike('AUDUSD', span=0.401)
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 1)
        with self.writer:
            self.writer.execute('UPDATE bars SET last_ts=?,n=3 WHERE asset=? AND minute=?',
                                (previous_minute+59, 'AUDUSD', previous_minute))

        self.restart()
        self.now = previous_minute+61
        # The larger AUDUSD bar is still in the closed-bar alert window but
        # already reported. The new NZDUSD forming bar must get this allowance.
        self.live_spike('NZDUSD', span=0.201)
        self.notifier.poll(self.path)
        self.assertEqual(self.signal_client.call.call_count, 2)
        text = self.signal_client.call.call_args.args[1]['text']
        self.assertIn(tg.asset_label('NZDUSD'), text)
        self.assertNotIn(tg.asset_label('AUDUSD'), text)
        self.assertIn('Прогноз не сформирован', text)

    def test_urgent_observation_rejects_future_or_wrong_epoch_catalog(self):
        self.now = self.start()+25
        self.live_spike()
        for updated, epoch in ((self.now+60,100), (self.now,99)):
            with self.subTest(updated=updated, epoch=epoch):
                with self.writer:
                    self.writer.execute('UPDATE market_assets SET updated=?,connection_epoch=? WHERE asset=?',
                                        (updated,epoch,'AUDUSD'))
                self.assertEqual(self.notifier.poll(self.path), 0)
        self.signal_client.call.assert_not_called()

    def test_urgent_observation_rechecks_stream_after_durable_claim(self):
        self.now = self.start()+25
        self.live_spike()
        original = self.store.trim_claim

        def delayed_claim(key, signals):
            original(key, signals)
            self.now += 6

        with patch.object(self.store, 'trim_claim', side_effect=delayed_claim):
            self.assertEqual(self.notifier.poll(self.path), 0)
        self.signal_client.call.assert_not_called()

    def test_urgent_observation_rechecks_actual_clock_after_final_database_read(self):
        from signaldesk.multi_notifications import MultiDispatcher
        self.now = self.start()+25
        self.live_spike()
        dispatcher = MultiDispatcher(self.notifier)
        self.notifier._multi_dispatcher = dispatcher
        original = dispatcher._spike
        urgent_reads = 0

        def delayed_final_read(db,asset,now):
            nonlocal urgent_reads
            result = original(db,asset,now)
            if asset=='AUDUSD':
                urgent_reads += 1
                if urgent_reads==4:self.now += 6
            return result

        with patch.object(dispatcher,'_spike',side_effect=delayed_final_read):
            self.assertEqual(self.notifier.poll(self.path),0)
        self.assertEqual(urgent_reads,4)
        self.signal_client.call.assert_not_called()

    def test_urgent_requires_strict_range_recent_close_payout_and_complete_bar(self):
        self.now = self.start()
        for index, condition in enumerate(('threshold', 'late', 'low_payout', 'incomplete')):
            if index:
                self.now = (int(self.now//60)+1)*60
            if condition == 'late':
                self.now += 5.01
            if condition == 'low_payout':
                self.drop('AUDUSD', payout=91)
            elif condition == 'incomplete':
                self.drop('AUDUSD', payout=95)
            self.spike('AUDUSD', span=0.200 if condition == 'threshold' else 0.201,
                       complete=condition != 'incomplete')
            self.signals()
            with self.subTest(condition=condition):
                self.assertEqual(self.notifier.poll(self.path), 3)
                self.assertEqual(self.signal_client.call.call_count, index+1)
                self.assert_body_assets(self.signal_client.call.call_args.args[1]['text'], fixtures.PAIRS[:3])

    def test_reservation_delay_cannot_send_stale_or_in_an_unreserved_minute(self):
        started = self.start()
        original_reserve = MultiPairLimiter.reserve_pairs
        for at, delay in ((started+0.1, 6), (started+119.9, 0.2)):
            self.now = at
            self.signals()

            def delayed_reserve(limiter, key, assets, now):
                result = original_reserve(limiter, key, assets, now)
                self.now += delay
                return result

            with self.subTest(delay=delay), patch.object(MultiPairLimiter, 'reserve_pairs', new=delayed_reserve):
                self.assertEqual(self.notifier.poll(self.path), 0)
            self.signal_client.call.assert_not_called()

        self.signals()
        self.assertEqual(self.notifier.poll(self.path), 3)
        self.assertEqual(self.signal_client.call.call_count, 1)


if __name__ == '__main__':
    unittest.main()

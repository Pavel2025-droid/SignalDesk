"""Independent SQLite reservations only; no source data, network or Telegram."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest

from signaldesk.delivery_limits import MultiPairLimiter


class MultiPairLimiterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'delivery.sqlite3'
        self.db = sqlite3.connect(self.path, timeout=5)
        self.addCleanup(self.db.close)
        self.limiter = MultiPairLimiter(self.db)

    def test_three_normal_pairs_and_additional_finishing_pairs_each_have_capacity(self):
        pool = ['EURUSD', 'GBPUSD', 'USDJPY']
        self.assertEqual(self.limiter.reserve_pairs('normal-source:1', pool, 1801), pool)
        self.assertEqual(self.limiter.reserve_pairs('overlap-source:2',
            ['EURUSD', 'AUDUSD', 'EURGBP'], 1802), ['AUDUSD', 'EURGBP'])
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM pair_forecast_minutes').fetchone()[0], 5)

    def test_repeated_pair_and_batch_are_never_granted_again_in_the_same_minute(self):
        self.assertEqual(self.limiter.reserve_pairs('batch', ['GBPUSD', 'EURUSD', 'GBPUSD'], 1801),
                         ['GBPUSD', 'EURUSD'])
        self.assertEqual(self.limiter.reserve_pairs('batch', ['EURUSD', 'GBPUSD'], 1802), [])
        self.assertEqual(self.limiter.reserve_pairs('other-batch', ['EURUSD', 'GBPUSD'], 1803), [])

    def test_no_response_then_restart_or_source_change_keeps_reserved_pairs_used(self):
        self.assertEqual(self.limiter.reserve_pairs('first-source:1', ['EURUSD'], 1801), ['EURUSD'])
        # An HTTP outcome is deliberately absent: no acknowledgement can release
        # an attempt that may already have reached Telegram.
        self.db.close()
        reopened = sqlite3.connect(self.path)
        self.addCleanup(reopened.close)
        limiter = MultiPairLimiter(reopened)
        self.assertEqual(limiter.reserve_pairs('second-source:1', ['EURUSD', 'GBPUSD'], 1802), ['GBPUSD'])

    def test_next_calendar_minute_is_available_less_than_sixty_seconds_later(self):
        self.assertEqual(self.limiter.reserve_pairs('before', ['EURUSD'], 1859.9), ['EURUSD'])
        self.assertEqual(self.limiter.reserve_pairs('after', ['EURUSD'], 1860), ['EURUSD'])
        self.assertEqual(self.limiter.reserve_pairs('same-minute', ['EURUSD'], 1919.9), [])

    def test_urgent_outside_pair_does_not_take_other_pairs_ordinary_capacity(self):
        pool = ['EURUSD', 'GBPUSD', 'USDJPY']
        self.assertEqual(self.limiter.reserve_pairs('pool', pool, 1801), pool)
        self.assertTrue(self.limiter.reserve_urgent('urgent', 'AUDUSD', 1740, 1801))
        self.assertFalse(self.limiter.reserve_urgent('other-urgent', 'NZDUSD', 1740, 1802))
        self.assertEqual(self.limiter.reserve_pairs('ordinary-extra', ['EURGBP'], 1802), ['EURGBP'])
        self.assertEqual(self.limiter.reserve_pairs('urgent-repeat', ['AUDUSD'], 1802), [])

    def test_ordinary_duplicate_does_not_spend_the_urgent_quota_or_bar(self):
        self.assertEqual(self.limiter.reserve_pairs('ordinary', ['EURUSD'], 1801), ['EURUSD'])
        self.assertFalse(self.limiter.reserve_urgent('duplicate', 'EURUSD', 1740, 1802))
        self.assertTrue(self.limiter.reserve_urgent('outside', 'AUDUSD', 1740, 1802))
        self.assertEqual(self.db.execute('SELECT asset FROM urgent_forecast_bars').fetchall(), [('AUDUSD',)])

    def test_same_closed_bar_cannot_repeat_after_restart_or_source_change(self):
        self.assertTrue(self.limiter.reserve_urgent('source-one', 'AUDUSD', 1740, 1801))
        self.db.close()
        reopened = sqlite3.connect(self.path)
        self.addCleanup(reopened.close)
        limiter = MultiPairLimiter(reopened)
        self.assertFalse(limiter.reserve_urgent('source-two', 'AUDUSD', 1740, 1861))
        # A blocked old bar spends neither the pair's new minute nor that
        # minute's one urgent allowance.
        self.assertEqual(limiter.reserve_pairs('ordinary', ['AUDUSD'], 1861), ['AUDUSD'])
        self.assertTrue(limiter.reserve_urgent('outside', 'NZDUSD', 1800, 1861))

    def test_new_closed_bar_for_the_same_asset_can_be_urgent_in_a_later_minute(self):
        self.assertTrue(self.limiter.reserve_urgent('first', 'AUDUSD', 1740, 1859.9))
        self.assertTrue(self.limiter.reserve_urgent('next', 'AUDUSD', 1800, 1860))

    def test_only_an_aligned_prior_closed_bar_is_accepted(self):
        for bar in (True, 1740.0, None, -60, 1741, 1800, 1860):
            with self.subTest(bar=bar), self.assertRaises(ValueError):
                self.limiter.reserve_urgent('invalid', 'AUDUSD', bar, 1801)
        self.assertTrue(self.limiter.reserve_urgent('valid', 'AUDUSD', 1740, 1801))

    def test_forming_bar_requires_opt_in_and_cannot_repeat_after_it_closes(self):
        with self.assertRaises(ValueError):
            self.limiter.reserve_urgent('future', 'AUDUSD', 1860, 1801, forming=True)
        with self.assertRaises(ValueError):
            self.limiter.reserve_urgent('current-without-opt-in', 'AUDUSD', 1800, 1801)
        self.assertTrue(self.limiter.reserve_urgent('current', 'AUDUSD', 1800, 1801, forming=True))
        self.assertFalse(self.limiter.reserve_urgent('closed-repeat', 'AUDUSD', 1800, 1861))
        self.assertTrue(self.limiter.reserve_urgent('other-pair', 'NZDUSD', 1800, 1861))

    def test_invalid_asset_or_time_cannot_partially_reserve_a_batch(self):
        with self.assertRaises(ValueError):
            self.limiter.reserve_pairs('invalid', ['EURUSD', 'bad\nasset'], 1801)
        for now in (True, None, -1, float('nan'), float('inf')):
            with self.subTest(now=now), self.assertRaises(ValueError):
                self.limiter.reserve_pairs('invalid', ['EURUSD'], now)
        self.assertEqual(self.limiter.reserve_pairs('valid', ['EURUSD'], 1801), ['EURUSD'])

    def test_empty_batch_needs_no_transaction_or_claim(self):
        self.assertEqual(self.limiter.reserve_pairs('empty', [], 1801), [])
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM pair_forecast_minutes').fetchone()[0], 0)

    def test_existing_caller_transaction_is_preserved_and_not_committed(self):
        self.db.execute('CREATE TABLE caller_state(value TEXT)')
        self.db.execute("INSERT INTO caller_state VALUES ('pending')")
        with self.assertRaises(ValueError):
            self.limiter.reserve_pairs('attempt', ['EURUSD'], 1801)
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertEqual(self.db.execute('SELECT * FROM caller_state').fetchall(), [])
        self.assertEqual(self.limiter.reserve_pairs('after-rollback', ['EURUSD'], 1801), ['EURUSD'])

    def test_database_failure_rolls_back_all_three_urgent_reservations(self):
        self.db.execute('''CREATE TRIGGER reject_urgent_bar BEFORE INSERT ON urgent_forecast_bars
            BEGIN SELECT RAISE(ABORT,'synthetic failure'); END''')
        with self.assertRaises(sqlite3.IntegrityError):
            self.limiter.reserve_urgent('failed', 'AUDUSD', 1740, 1801)
        for table in ('pair_forecast_minutes', 'urgent_forecast_minutes', 'urgent_forecast_bars'):
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0], 0)
        self.db.execute('DROP TRIGGER reject_urgent_bar')
        self.assertTrue(self.limiter.reserve_urgent('next', 'NZDUSD', 1740, 1801))

    def concurrent(self, functions):
        barrier = threading.Barrier(len(functions))

        def run(function):
            db = sqlite3.connect(self.path, timeout=5)
            try:
                limiter = MultiPairLimiter(db)
                barrier.wait(timeout=5)
                return function(limiter)
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=len(functions)) as executor:
            return list(executor.map(run, functions))

    def test_concurrent_normal_sources_cannot_duplicate_any_pair(self):
        pool = ['EURUSD', 'GBPUSD', 'USDJPY']
        results = self.concurrent([
            lambda limiter: limiter.reserve_pairs('source-one', pool, 1801),
            lambda limiter: limiter.reserve_pairs('source-two', pool, 1801),
        ])
        self.assertEqual(sorted(map(len, results)), [0, 3])
        self.assertEqual(sorted(asset for result in results for asset in result), sorted(pool))

    def test_concurrent_outside_pairs_have_one_urgent_winner_and_no_losing_pair_claim(self):
        assets = ['AUDUSD', 'NZDUSD']
        results = self.concurrent([
            lambda limiter: limiter.reserve_urgent('first', assets[0], 1740, 1801),
            lambda limiter: limiter.reserve_urgent('second', assets[1], 1740, 1801),
        ])
        self.assertEqual(sorted(results), [False, True])
        for table in ('pair_forecast_minutes', 'urgent_forecast_minutes', 'urgent_forecast_bars'):
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0], 1)
        losing_asset = assets[results.index(False)]
        self.assertEqual(self.limiter.reserve_pairs('ordinary-loser', [losing_asset], 1801), [losing_asset])

    def test_concurrent_ordinary_and_urgent_same_pair_share_one_pair_allowance(self):
        ordinary, urgent = self.concurrent([
            lambda limiter: limiter.reserve_pairs('ordinary', ['EURUSD'], 1801),
            lambda limiter: limiter.reserve_urgent('urgent', 'EURUSD', 1740, 1801),
        ])
        self.assertEqual(bool(ordinary) + urgent, 1)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM pair_forecast_minutes').fetchone()[0], 1)
        self.assertEqual(self.limiter.reserve_urgent('outside', 'AUDUSD', 1740, 1801), not urgent)


if __name__ == '__main__':
    unittest.main()

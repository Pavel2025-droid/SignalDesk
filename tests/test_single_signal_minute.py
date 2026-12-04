"""Durable forecast-minute claims over isolated databases; no Telegram access."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import threading
import unittest

from signaldesk.telegram_notify import DeliveryStore


class ForecastMinuteStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.folder = self.root / 'delivery'
        self.source = self.root / 'first_source' / 'analysis.sqlite3'
        self.store = DeliveryStore(self.folder, self.source)
        self.addCleanup(self.store.close)

    def test_claim_is_global_across_sources_pairs_and_repeated_batch_keys(self):
        self.assertTrue(self.store.claim_forecast_minute('first-source:EURUSD:1', 1801))
        self.assertFalse(self.store.claim_forecast_minute('second-source:GBPUSD:1', 1802))
        self.assertFalse(self.store.claim_forecast_minute('first-source:EURUSD:1', 1803))
        self.assertEqual(self.store.db.execute('SELECT minute,batch,claimed FROM forecast_minutes').fetchall(),
                         [(30, 'first-source:EURUSD:1', 1801)])

    def test_reopening_with_another_source_keeps_the_minute_used(self):
        self.assertTrue(self.store.claim_forecast_minute('source-one', 1859.9))
        self.store.close()
        reopened = DeliveryStore(self.folder, self.root / 'second_source' / 'analysis.sqlite3')
        self.addCleanup(reopened.close)
        self.assertFalse(reopened.claim_forecast_minute('source-two', 1859.99))
        self.assertTrue(reopened.claim_forecast_minute('source-two', 1860))

    def test_calendar_boundary_is_not_a_sliding_sixty_second_limit(self):
        self.assertTrue(self.store.claim_forecast_minute('before-boundary', 1859.99))
        self.assertTrue(self.store.claim_forecast_minute('after-boundary', 1860))
        self.assertFalse(self.store.claim_forecast_minute('same-new-minute', 1919.99))
        self.assertEqual(self.store.db.execute('SELECT minute FROM forecast_minutes ORDER BY minute').fetchall(),
                         [(30,), (31,)])

    def test_legacy_attempt_near_boundary_reserves_the_possible_request_minute(self):
        attempts = [('legacy-sent', 1859.9, 'SENT'), ('legacy-unknown', 1979.9, 'UNKNOWN')]
        with self.store.db:
            self.store.db.executemany('INSERT INTO deliveries VALUES (?,?,?,?,?,NULL,NULL)',
                [(key, 'legacy-source', '[1]', created, status) for key, created, status in attempts])
        self.store.close()
        reopened = DeliveryStore(self.folder, self.source)
        self.addCleanup(reopened.close)

        for key, created, _ in attempts:
            with self.subTest(key=key):
                # Old ledgers recorded intent time before a possible short wait.
                self.assertFalse(reopened.claim_forecast_minute('replacement-' + key, created+1))
        self.assertTrue(reopened.claim_forecast_minute('later-minute', 2040))

    def test_two_concurrent_connections_have_exactly_one_winner(self):
        barrier = threading.Barrier(2)

        def claim(index):
            store = DeliveryStore(self.folder, self.source)
            try:
                barrier.wait(timeout=5)
                return store.claim_forecast_minute('concurrent-' + str(index), 1801)
            finally:
                store.close()

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(claim, range(2)))
        self.assertEqual(sorted(results), [False, True])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM forecast_minutes').fetchone()[0], 1)


if __name__ == '__main__':
    unittest.main()

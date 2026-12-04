import unittest

from signaldesk import core
from signaldesk.chart import aggregate_candles, close_average


class ChartTests(unittest.TestCase):
    def test_ohlc_is_derived_from_observations_in_chronological_order(self):
        candles = aggregate_candles([(65, 12.0), (5, 10.0), (15, 8.0), (55, 11.0), (25, 14.0)])
        self.assertEqual(len(candles), 2)
        self.assertEqual((candles[0].ts, candles[0].open, candles[0].high, candles[0].low, candles[0].close, candles[0].observations), (0, 10.0, 14.0, 8.0, 11.0, 4))
        self.assertEqual((candles[1].ts, candles[1].open, candles[1].close), (60, 12.0, 12.0))

    def test_empty_minutes_are_not_fabricated(self):
        candles = aggregate_candles([(0, 10), (180, 11)])
        self.assertEqual([c.ts for c in candles], [0, 180])

    def test_candle_boundary_uses_utc_unix_seconds(self):
        self.assertEqual([c.ts for c in aggregate_candles([(59, 10), (60, 11)])], [0, 60])

    def test_no_candles_for_ambiguous_sources(self):
        db = core.connect(':memory:')
        self.addCleanup(db.close)
        db.executemany('INSERT INTO ticks VALUES (?,?,?,?)', [('EUR/USD', 0, 10, 'csv'), ('EUR/USD', 1, 11, 'other')])
        self.assertEqual(aggregate_candles(core.recent(db, 'EUR/USD')), [])
        self.assertEqual(len(aggregate_candles(core.recent(db, 'EUR/USD', source='csv'))), 1)

    def test_sma_waits_for_complete_candle_window(self):
        candles = aggregate_candles([(n*60, float(n+1)) for n in range(11)])
        self.assertEqual(close_average(candles[:9]), [])
        self.assertEqual(close_average(candles), [(9, 5.5), (10, 6.5)])

    def test_bad_quote_values_are_rejected(self):
        for row in [(True, 1), (0.5, 1), (0, float('nan')), (0, float('inf')), (0, 0), (0, -1), (0, True)]:
            with self.subTest(row=row), self.assertRaises(ValueError):
                aggregate_candles([row])


if __name__ == '__main__':
    unittest.main()

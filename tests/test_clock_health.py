import sqlite3
import unittest

from signaldesk.clock_health import ClockMonitor, measure

NOW = 1_800_000_000.0


class ClockHealthTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('''CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,raw_ts REAL,
            PRIMARY KEY(asset,ts))''')

    def feed(self, lag, count=30, kind='stream', base=NOW - 100):
        # ``base`` is when the first quote was received; the source stamps it ``lag`` earlier.
        for index in range(count):
            received = base + index * 0.5
            ts = received - lag
            self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?,?)',
                            ('EURUSD', ts, 1.1, kind, received, ts + 7200))
        self.db.commit()

    def test_healthy_feed(self):
        self.feed(0.4)
        result = measure(self.db, NOW)
        self.assertEqual((result['status'], result['n']), ('OK', 30))
        self.assertAlmostEqual(result['median'], 0.4, places=5)

    def test_source_ahead_of_local_clock(self):
        self.feed(-3.0)
        self.assertEqual(measure(self.db, NOW)['status'], 'SOURCE_AHEAD')

    def test_high_lag(self):
        self.feed(9.0)
        self.assertEqual(measure(self.db, NOW)['status'], 'HIGH_LAG')

    def test_wrong_offset_is_visible(self):
        # If the source stopped using UTC+2 and the offset were still applied,
        # every quote would look two hours old or in the future.
        self.feed(7200.0)
        self.assertEqual(measure(self.db, NOW)['status'], 'HIGH_LAG')
        self.db.execute('DELETE FROM quotes')
        self.feed(-7200.0)
        self.assertEqual(measure(self.db, NOW)['status'], 'SOURCE_AHEAD')

    def test_history_rows_and_old_rows_are_ignored(self):
        self.feed(60.0, kind='history')
        self.feed(0.2, count=5, base=NOW - 5000)
        result = measure(self.db, NOW)
        self.assertEqual((result['status'], result['n']), ('NO_DATA', 0))

    def test_too_few_samples_and_missing_table(self):
        self.feed(0.1, count=5)
        self.assertEqual(measure(self.db, NOW)['status'], 'INSUFFICIENT')
        empty_db = sqlite3.connect(':memory:')
        self.addCleanup(empty_db.close)
        self.assertEqual(measure(empty_db, NOW)['status'], 'NO_DATA')

    def test_backwards_clock_jump_does_not_suspend_monitor(self):
        monitor = ClockMonitor(interval=300)
        self.feed(0.3)
        self.assertEqual(monitor.poll(self.db, NOW, lambda _: None)['status'], 'OK')
        # The old received timestamps now lie in the future. Waiting two hours
        # to notice the gap would hide the very clock error being monitored.
        self.assertEqual(monitor.poll(self.db, NOW - 7200, lambda _: None)['status'], 'NO_DATA')
        self.db.execute('DELETE FROM quotes')
        self.feed(-4.0, base=NOW - 7200 - 20)
        events = []
        self.assertEqual(monitor.poll(self.db, NOW - 7200 + 300, events.append)['status'], 'SOURCE_AHEAD')
        self.assertEqual(events, ['CLOCK_SOURCE_AHEAD'])

    def test_monitor_reports_only_changes_with_fixed_codes(self):
        events = []
        monitor = ClockMonitor(interval=300)
        self.feed(0.3)
        monitor.poll(self.db, NOW, events.append)
        self.assertEqual(events, [])  # the first healthy reading is not an event
        self.assertIsNone(monitor.poll(self.db, NOW + 100, events.append))  # not due yet
        self.db.execute('DELETE FROM quotes')
        self.feed(9.0, base=NOW + 200)
        monitor.poll(self.db, NOW + 400, events.append)
        monitor.poll(self.db, NOW + 800, events.append)
        self.assertEqual(events, ['CLOCK_HIGH_LAG'])  # repeated reading adds nothing
        self.db.execute('DELETE FROM quotes')
        self.feed(0.3, base=NOW + 1000)
        monitor.poll(self.db, NOW + 1200, events.append)
        self.assertEqual(events, ['CLOCK_HIGH_LAG', 'CLOCK_OK'])

    def test_monitor_first_reading_can_be_a_problem(self):
        events = []
        self.feed(-4.0)
        ClockMonitor().poll(self.db, NOW, events.append)
        self.assertEqual(events, ['CLOCK_SOURCE_AHEAD'])


if __name__ == '__main__':
    unittest.main()

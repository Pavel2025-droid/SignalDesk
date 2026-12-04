import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from signaldesk.price_spikes import detect_live_spike, detect_spike


SCHEMA = '''CREATE TABLE bars(
    asset TEXT,minute INTEGER,o REAL,h REAL,l REAL,c REAL,
    first_ts REAL,last_ts REAL,n INTEGER,PRIMARY KEY(asset,minute))'''


class PriceSpikeTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute(SCHEMA)

    def bar(self, asset='EURUSD', minute=1200, **changes):
        values = dict(o=1.2, h=1.401, l=1.2, c=1.401,
                      first_ts=minute + 1, last_ts=minute + 59, n=2)
        values.update(changes)
        self.db.execute('INSERT OR REPLACE INTO bars VALUES (?,?,?,?,?,?,?,?,?)',
                        (asset, minute, *(values[key] for key in
                         ('o', 'h', 'l', 'c', 'first_ts', 'last_ts', 'n'))))

    def test_exact_threshold_is_not_a_spike_despite_float_subtraction(self):
        self.bar(o=1.2, h=1.4, l=1.2, c=1.4)
        self.assertGreater(1.4 - 1.2, 0.2 - 1e-15)
        self.assertIsNone(detect_spike(self.db, 'EURUSD', 1260))
        self.bar(o=0.9, h=1.1, l=0.9, c=1.1)
        self.assertGreater(1.1 - 0.9, 0.2)
        self.assertIsNone(detect_spike(self.db, 'EURUSD', 1260))

    def test_201_absolute_units_returns_up_spike(self):
        self.bar()
        self.assertEqual(detect_spike(self.db, 'EURUSD', 1260), {
            'minute': 1200, 'range': 0.201, 'body': 0.201,
            'direction': 'up', 'threshold': 0.2, 'marker': '🟢🟢🟢',
        })

    def test_down_and_wick_spikes_use_body_direction(self):
        for opened, closed, direction, body, marker in (
                (1.401, 1.2, 'down', -0.201, '🔴🔴🔴'),
                (1.25, 1.3, 'up', 0.05, '🟢🟢🟢'),
                (1.3, 1.25, 'down', -0.05, '🔴🔴🔴'),
                (1.25, 1.25, 'mixed', 0.0, '⚠️')):
            with self.subTest(direction=direction, opened=opened):
                self.bar(o=opened, c=closed)
                spike = detect_spike(self.db, 'EURUSD', 1260)
                self.assertEqual(spike['direction'], direction)
                self.assertEqual(spike['range'], 0.201)
                self.assertEqual(spike['body'], body)
                self.assertEqual(spike['marker'], marker)

    def test_threshold_is_absolute_not_percent(self):
        self.bar(o=1000, h=1000.201, l=1000, c=1000.201)
        self.assertEqual(detect_spike(self.db, 'EURUSD', 1260)['range'], 0.201)
        self.assertIsNone(detect_spike(self.db, 'EURUSD', 1260, threshold=0.201))
        self.assertIsNotNone(detect_spike(self.db, 'EURUSD', 1260, threshold=0.199))

    def test_only_immediately_previous_closed_bar_is_considered(self):
        self.bar(minute=1140)
        self.bar(minute=1260)
        self.bar(minute=1320)
        self.bar(asset='OTHER')
        self.assertIsNone(detect_spike(self.db, 'EURUSD', 1260))
        self.bar()
        self.assertEqual(detect_spike(self.db, 'EURUSD', 1259.999)['minute'], 1140)
        self.assertEqual(detect_spike(self.db, 'EURUSD', 1319.999)['minute'], 1200)

    def test_incomplete_or_out_of_minute_observations_are_rejected(self):
        for changes in ({'n': 1}, {'n': 2.5}, {'first_ts': 1210.001},
                        {'last_ts': 1249.999}, {'first_ts': 1199.999},
                        {'last_ts': 1260}, {'first_ts': 1259, 'last_ts': 1201}):
            with self.subTest(changes=changes):
                self.bar(**changes)
                self.assertIsNone(detect_spike(self.db, 'EURUSD', 1260))
        self.bar(first_ts=1210, last_ts=1250)
        self.assertIsNotNone(detect_spike(self.db, 'EURUSD', 1260))

    def test_nonfinite_nonpositive_and_inconsistent_prices_are_rejected(self):
        for changes in ({'o': 0}, {'l': -1}, {'h': float('inf')},
                        {'c': float('nan')}, {'o': 1.5}, {'c': 1.1},
                        {'h': 1.1}, {'first_ts': float('inf')},
                        {'last_ts': None}, {'n': None}):
            with self.subTest(changes=changes):
                self.bar(**changes)
                self.assertIsNone(detect_spike(self.db, 'EURUSD', 1260))

    def test_invalid_request_values_return_no_spike(self):
        self.bar()
        for created in (None, True, 0, -1, float('inf'), float('nan'), 'bad'):
            with self.subTest(created=created):
                self.assertIsNone(detect_spike(self.db, 'EURUSD', created))
        for threshold in (None, True, 0, -1, float('inf'), float('nan'), 'bad'):
            with self.subTest(threshold=threshold):
                self.assertIsNone(detect_spike(self.db, 'EURUSD', 1260, threshold=threshold))
        for asset in (None, True, ''):
            self.assertIsNone(detect_spike(self.db, asset, 1260))

    def test_missing_or_old_schema_is_tolerated_without_creating_tables(self):
        with closing(sqlite3.connect(':memory:')) as db:
            self.assertIsNone(detect_spike(db, 'EURUSD', 1260))
            self.assertEqual(db.execute('SELECT name FROM sqlite_master').fetchall(), [])
            db.execute('CREATE TABLE bars(asset TEXT,minute INTEGER)')
            db.execute("INSERT INTO bars VALUES ('EURUSD',1200)")
            self.assertIsNone(detect_spike(db, 'EURUSD', 1260))
            self.assertEqual([row[1] for row in db.execute('PRAGMA table_info(bars)')],
                             ['asset', 'minute'])

    def test_detection_is_read_only_and_keeps_callers_transaction(self):
        self.bar()
        before = list(self.db.iterdump())
        changes = self.db.total_changes
        statements = []
        self.db.set_trace_callback(statements.append)
        try:
            self.assertIsNotNone(detect_spike(self.db, 'EURUSD', 1260))
        finally:
            self.db.set_trace_callback(None)
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(self.db.total_changes, changes)
        self.assertEqual(list(self.db.iterdump()), before)
        self.assertTrue(statements)
        self.assertTrue(all(statement.startswith('SELECT ') for statement in statements))

    def test_read_only_file_connection_keeps_source_bytes_unchanged(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'collector.sqlite3'
            with closing(sqlite3.connect(path)) as writer:
                writer.execute(SCHEMA)
                writer.execute('INSERT INTO bars VALUES (?,?,?,?,?,?,?,?,?)',
                               ('EURUSD', 1200, 1.2, 1.401, 1.2, 1.401, 1201, 1259, 2))
                writer.commit()
            before = path.read_bytes()
            with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as reader:
                self.assertIsNotNone(detect_spike(reader, 'EURUSD', 1260))
            self.assertEqual(path.read_bytes(), before)


class LivePriceSpikeTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute(SCHEMA)
        self.db.execute('''CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,
                          kind TEXT,received REAL,raw_ts REAL,PRIMARY KEY(asset,ts))''')

    def bar(self, **changes):
        values = dict(asset='EURUSD', minute=1200, o=1.2, h=1.401, l=1.2, c=1.401,
                      first_ts=1235, last_ts=1240, n=2)
        values.update(changes)
        self.db.execute('INSERT OR REPLACE INTO bars VALUES (?,?,?,?,?,?,?,?,?)',
                        tuple(values[key] for key in
                              ('asset', 'minute', 'o', 'h', 'l', 'c', 'first_ts', 'last_ts', 'n')))

    def quote(self, ts=1240, received=1240, kind='stream', asset='EURUSD'):
        self.db.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?,?)',
                        (asset, ts, 1.401, kind, received, ts))

    def test_forming_bar_triggers_immediately_without_full_minute_span(self):
        self.bar()
        self.quote()
        self.assertEqual(detect_live_spike(self.db, 'EURUSD', 1240), {
            'minute': 1200, 'range': 0.201, 'body': 0.201, 'direction': 'up',
            'threshold': 0.2, 'marker': '🟢🟢🟢', 'forming': True,
        })
        self.assertIsNone(detect_spike(self.db, 'EURUSD', 1240))

    def test_live_down_and_mixed_use_actual_body_markers(self):
        self.quote()
        for opened, closed, direction, marker in (
                (1.401, 1.2, 'down', '🔴🔴🔴'),
                (1.25, 1.25, 'mixed', '⚠️')):
            with self.subTest(direction=direction):
                self.bar(o=opened, c=closed)
                spike = detect_live_spike(self.db, 'EURUSD', 1240)
                self.assertEqual(spike['direction'], direction)
                self.assertEqual(spike['marker'], marker)

    def test_exact_threshold_remains_strict_for_live_bar(self):
        self.bar(o=0.9, h=1.1, l=0.9, c=1.1)
        self.quote()
        self.assertGreater(1.1 - 0.9, 0.2)
        self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1240))

    def test_future_or_stale_bar_observation_is_rejected(self):
        self.quote()
        for changes in ({'last_ts': 1240.001}, {'last_ts': 1234.999, 'first_ts': 1230},
                        {'first_ts': 1199}, {'first_ts': 1241}, {'n': 1}, {'n': 2.5},
                        {'o': 0}, {'h': float('inf')}, {'c': 1.1}, {'last_ts': None}):
            with self.subTest(changes=changes):
                self.bar(**changes)
                self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1240))
        self.bar(first_ts=1235, last_ts=1235)
        self.assertIsNotNone(detect_live_spike(self.db, 'EURUSD', 1240))

    def test_future_or_stale_stream_timestamp_and_receipt_are_rejected(self):
        self.bar()
        for ts, received in ((1240.001, 1240), (1240, 1240.001),
                             (1234.999, 1240), (1240, 1234.999),
                             (float('inf'), 1240), (1240, None)):
            with self.subTest(ts=ts, received=received):
                self.db.execute('DELETE FROM quotes')
                self.quote(ts=ts, received=received)
                self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1240))
        self.db.execute('DELETE FROM quotes')
        self.quote(ts=1235, received=1235)
        self.assertIsNotNone(detect_live_spike(self.db, 'EURUSD', 1240))

    def test_history_only_and_other_asset_stream_do_not_qualify(self):
        self.bar()
        self.quote(kind='history')
        self.quote(asset='OTHER')
        self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1240))

    def test_latest_future_stream_is_not_hidden_by_an_older_valid_quote(self):
        self.bar()
        self.quote()
        self.quote(ts=1241, received=1240)
        self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1240))

    def test_previous_minute_stream_does_not_validate_current_history_bar(self):
        self.bar(first_ts=1200, last_ts=1201)
        self.quote(ts=1199, received=1201)
        self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1201))

    def test_only_current_minute_is_considered(self):
        self.bar(minute=1140, first_ts=1195, last_ts=1199)
        self.bar(minute=1260, first_ts=1260, last_ts=1261)
        self.quote()
        self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1240))

    def test_live_detection_is_read_only_and_leaves_transaction_unchanged(self):
        self.bar()
        self.quote()
        before = list(self.db.iterdump())
        changes = self.db.total_changes
        statements = []
        self.db.set_trace_callback(statements.append)
        try:
            self.assertIsNotNone(detect_live_spike(self.db, 'EURUSD', 1240))
        finally:
            self.db.set_trace_callback(None)
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(self.db.total_changes, changes)
        self.assertEqual(list(self.db.iterdump()), before)
        self.assertTrue(statements)
        self.assertTrue(all(statement.startswith('SELECT ') for statement in statements))

    def test_missing_live_schema_is_tolerated(self):
        self.bar()
        self.db.execute('DROP TABLE quotes')
        self.assertIsNone(detect_live_spike(self.db, 'EURUSD', 1240))


if __name__ == '__main__':
    unittest.main()

import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from signaldesk.model_validation import MODEL
from signaldesk.payout_history import load_events, main, payout_at, realized_by_payout


class PayoutHistoryTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript('''
            CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
            CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,due REAL,
                entry_ts REAL,entry REAL,direction TEXT,status TEXT DEFAULT 'PENDING',exit REAL,outcome TEXT);''')

    def payout(self, asset, ts, value, available=1):
        self.db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,1)', (asset, ts, value, available))

    def closed(self, asset, created, outcome, model=MODEL):
        self.db.execute("INSERT INTO predictions(asset,model,created,due,status,outcome) VALUES (?,?,?,?,'CLOSED',?)",
                        (asset, model, created, created + 60, outcome))

    def test_asset_filter_limits_the_cohort(self):
        self.payout('EURUSD', 1, 92)
        self.payout('GBPUSD', 1, 80)
        self.closed('EURUSD', 10, 'WIN')
        self.closed('GBPUSD', 20, 'LOSS')
        both = realized_by_payout(self.db)
        eur = realized_by_payout(self.db, asset='EURUSD')
        self.assertEqual((both['with_known_payout'], both['asset']), (2, None))
        self.assertEqual((eur['with_known_payout'], eur['wins'], eur['asset']), (1, 1, 'EURUSD'))
        self.assertEqual(realized_by_payout(self.db, asset='USDJPY')['with_known_payout'], 0)

    def test_payout_in_force_at_the_moment_of_the_signal(self):
        self.payout('EURUSD', 100, 92)
        self.payout('EURUSD', 200, 80)
        events = load_events(self.db)
        self.assertIsNone(payout_at(events, 'EURUSD', 99))
        self.assertEqual(payout_at(events, 'EURUSD', 100), (92.0, True))
        self.assertEqual(payout_at(events, 'EURUSD', 199.9), (92.0, True))
        self.assertEqual(payout_at(events, 'EURUSD', 500), (80.0, True))
        self.assertIsNone(payout_at(events, 'GBPUSD', 500))
        self.assertIsNone(payout_at(events, 'EURUSD', float('nan')))

    def test_invalid_payout_is_unknown(self):
        for value in (0, -3, 140, None):
            self.payout('EURUSD', 100, value)
        self.assertIsNone(payout_at(load_events(self.db), 'EURUSD', 101))

    def test_invalid_newer_payout_does_not_reuse_old_rate(self):
        self.payout('EURUSD', 0, 92)
        self.payout('EURUSD', 20, 0)
        self.payout('EURUSD', 40, 85)
        self.closed('EURUSD', 10, 'WIN')
        self.closed('EURUSD', 30, 'WIN')
        self.closed('EURUSD', 50, 'LOSS')
        summary = realized_by_payout(self.db)
        self.assertEqual((summary['with_known_payout'], summary['payout_unknown']), (2, 1))
        self.assertAlmostEqual(summary['realized_return_per_stake'], (0.92 - 1) / 2)
        self.assertFalse(summary['executed_trade_profit'])

    def test_conflicting_same_time_payouts_are_not_selected_arbitrarily(self):
        self.payout('EURUSD', 10, 92)
        self.payout('EURUSD', 10, 80)
        self.payout('EURUSD', 20, 85)
        events = load_events(self.db)
        self.assertIsNone(payout_at(events, 'EURUSD', 15))
        self.assertEqual(payout_at(events, 'EURUSD', 20), (85.0, True))

    def test_read_failure_and_invalid_window_are_not_empty_success(self):
        with self.assertRaises(ValueError):
            realized_by_payout(self.db, since=float('nan'))
        with self.assertRaises(ValueError):
            realized_by_payout(self.db, since=20, until=10)
        self.db.execute('DROP TABLE predictions')
        with self.assertRaises(sqlite3.OperationalError):
            realized_by_payout(self.db)

    def test_cli_schema_failure_reports_unavailable(self):
        with tempfile.TemporaryDirectory() as folder:
            with contextlib.closing(sqlite3.connect(Path(folder) / 'analysis.sqlite3')):
                pass
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(main(['--folder', folder]), 2)
            report = json.loads(out.getvalue())
            self.assertEqual(report['state'], 'unavailable')
            self.assertNotIn('wins', report)

    def test_realized_return_uses_each_signals_own_payout(self):
        self.payout('EURUSD', 0, 92)
        self.payout('EURUSD', 1000, 80)
        self.closed('EURUSD', 10, 'WIN')      # +0.92
        self.closed('EURUSD', 20, 'LOSS')     # -1
        self.closed('EURUSD', 1100, 'WIN')    # +0.80
        self.closed('EURUSD', 1200, 'LOSS')   # -1
        summary = realized_by_payout(self.db)
        self.assertEqual((summary['with_known_payout'], summary['wins']), (4, 2))
        self.assertAlmostEqual(summary['mean_payout_percent'], 86.0)
        self.assertAlmostEqual(summary['mean_required_win_rate'], (2 / 1.92 + 2 / 1.8) / 4)
        self.assertAlmostEqual(summary['realized_return_per_stake'], (0.92 - 1 + 0.80 - 1) / 4)
        self.assertAlmostEqual(summary['win_rate_minus_required'],
                               0.5 - summary['mean_required_win_rate'])

    def test_ties_other_models_unknown_payout_and_unavailable_assets(self):
        self.payout('EURUSD', 0, 92)
        self.payout('GBPUSD', 0, 90, available=0)
        self.closed('EURUSD', 10, 'TIE')
        self.closed('EURUSD', 20, 'WIN', model='other')
        self.closed('USDJPY', 30, 'WIN')      # no payout history
        self.closed('GBPUSD', 40, 'LOSS')     # payout known but asset was unavailable
        self.closed('EURUSD', 50, 'WIN')
        summary = realized_by_payout(self.db)
        self.assertEqual(summary['closed_decisive'], 3)
        self.assertEqual((summary['with_known_payout'], summary['payout_unknown']), (2, 1))
        self.assertEqual(summary['asset_unavailable_at_signal'], 1)
        self.assertEqual(summary['wins'], 1)

    def test_time_window_and_empty_result(self):
        self.payout('EURUSD', 0, 92)
        self.closed('EURUSD', 10, 'WIN')
        self.closed('EURUSD', 500, 'LOSS')
        self.assertEqual(realized_by_payout(self.db, since=100)['wins'], 0)
        self.assertEqual(realized_by_payout(self.db, until=100)['wins'], 1)
        empty = realized_by_payout(self.db, since=10_000)
        self.assertEqual(empty['with_known_payout'], 0)
        self.assertIsNone(empty['win_rate'])
        self.assertNotIn('win_rate_minus_required', empty)

    def test_command_line_is_read_only_and_reports_json(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'analysis.sqlite3'
            file_db = sqlite3.connect(path)
            file_db.executescript('''
                CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
                CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,due REAL,
                    entry_ts REAL,entry REAL,direction TEXT,status TEXT,exit REAL,outcome TEXT);
                INSERT INTO asset_payout_events VALUES ('EURUSD',0,92,1,1);''')
            file_db.execute("INSERT INTO predictions(asset,model,created,status,outcome) VALUES ('EURUSD',?,10,'CLOSED','WIN')", (MODEL,))
            file_db.commit()
            file_db.close()
            before = path.read_bytes()
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(main(['--folder', folder]), 0)
            self.assertEqual(json.loads(out.getvalue())['wins'], 1)
            self.assertEqual(path.read_bytes(), before)
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(['--folder', folder + '/missing']), 2)


if __name__ == '__main__':
    unittest.main()

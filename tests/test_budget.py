import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from signaldesk import budget

# 2026-01-07 12:00 UTC is a Wednesday; with UTC+3 the local day starts at 2026-01-06 21:00 UTC.
NOW = 1767787200.0
MIDNIGHT = NOW - 15 * 3600


def settled(*items):
    """(minutes_before_now, amount, profit) -> sorted settled tuples."""
    return sorted((NOW - minutes * 60, amount, profit) for minutes, amount, profit in items)


class EvaluateTests(unittest.TestCase):
    def test_no_data(self):
        self.assertEqual(budget.evaluate([], NOW)['status'], 'NO_DATA')

    def test_ok_when_far_from_limits(self):
        result = budget.evaluate(settled((10, 1, -1), (20, 1, 0.92)), NOW)
        self.assertEqual(result['status'], 'OK')
        self.assertEqual(result['today']['limit'], 20.0)
        self.assertAlmostEqual(result['today']['net'], -0.08)
        self.assertEqual(result['loss_streak'], 1)

    def test_limits_scale_with_the_base_stake(self):
        result = budget.evaluate(settled((10, 10, -10), (20, 30, 27.6)), NOW)
        self.assertEqual(result['base_stake'], 10)
        self.assertEqual(result['today']['limit'], 200.0)
        self.assertEqual(budget.evaluate(settled((10, 10, -10)), NOW, base_stake=5)['today']['limit'], 100.0)

    def test_daily_limit_reached_stops(self):
        trades = settled((50, 1, -1), (40, 3, -3), (30, 9, -9), (20, 9, -9))
        result = budget.evaluate(trades, NOW, max_streak=10)
        self.assertEqual(result['status'], 'STOP')
        self.assertTrue(any('день' in reason for reason in result['reasons']))
        self.assertEqual(result['today']['remaining'], 0.0)

    def test_warn_at_eighty_percent_but_not_before(self):
        below = budget.evaluate(settled((20, 1, -1), (10, 14.9, -14.9)), NOW, max_streak=10)
        self.assertEqual(below['status'], 'OK')
        exact = budget.evaluate(settled((20, 1, -1), (10, 15, -15)), NOW, max_streak=10)
        self.assertEqual(exact['status'], 'WARN')
        self.assertTrue(any('80%' in reason for reason in exact['reasons']))

    def test_limit_is_reached_exactly_at_one_hundred_percent(self):
        under = budget.evaluate(settled((30, 1, 0.0), (10, 19.9, -19.9)), NOW, max_streak=10)
        self.assertNotEqual(under['status'], 'STOP')
        exact = budget.evaluate(settled((30, 1, 0.0), (10, 20, -20)), NOW, max_streak=10)
        self.assertEqual(exact['status'], 'STOP')

    def test_weekly_statistics_ignore_older_orders(self):
        old = [(NOW - 9 * 86400 + i, 5, -5) for i in range(4)]
        result = budget.evaluate(old + [(NOW - 600, 1, 0.9)], NOW, max_streak=10)
        self.assertEqual(result['longest_loss_streak_week'], 0)
        self.assertEqual(result['max_drawdown_week'], 0.0)
        self.assertEqual(result['max_stake_week'], 1)

    def test_streak_stops_and_a_win_resets_it(self):
        stopped = budget.evaluate(settled((30, 1, -1), (20, 1, -1), (10, 1, -1)), NOW)
        self.assertEqual((stopped['status'], stopped['loss_streak']), ('STOP', 3))
        reset = budget.evaluate(settled((40, 1, -1), (30, 1, -1), (20, 1, 0.9), (10, 1, -1)), NOW)
        self.assertEqual(reset['loss_streak'], 1)
        self.assertEqual(reset['longest_loss_streak_week'], 2)

    def test_tie_breaks_the_streak(self):
        result = budget.evaluate(settled((30, 1, -1), (20, 1, 0.0), (10, 1, -1)), NOW)
        self.assertEqual(result['loss_streak'], 1)

    def test_warning_one_loss_before_the_streak_limit(self):
        result = budget.evaluate(settled((20, 1, -1), (10, 1, -1)), NOW)
        self.assertEqual(result['status'], 'WARN')

    def test_yesterdays_loss_does_not_use_todays_budget_but_uses_the_week(self):
        trades = settled((15 * 60 + 60, 1, -1), (60 * 30, 10, -10), (10, 1, 0.92))
        result = budget.evaluate(trades, NOW, max_streak=10)
        self.assertEqual(result['today']['closed'], 1)
        self.assertEqual(result['today']['loss_used'], 0.0)
        self.assertEqual(result['week']['closed'], 3)
        self.assertAlmostEqual(result['week']['net'], -10.08)

    def test_day_boundary_follows_the_utc_offset(self):
        self.assertEqual(budget.day_start(NOW, 3), MIDNIGHT)
        self.assertEqual(budget.day_start(NOW, 0), NOW - 12 * 3600)
        self.assertEqual(budget.day_start(NOW - 1, 3), MIDNIGHT)
        self.assertEqual(budget.day_start(MIDNIGHT, 3), MIDNIGHT)
        self.assertEqual(budget.day_start(MIDNIGHT - 1, 3), MIDNIGHT - 86400)

    def test_old_orders_are_outside_the_week_but_count_for_the_streak(self):
        old = [(NOW - 9 * 86400 + i, 1, -1) for i in range(3)]
        result = budget.evaluate(old, NOW)
        self.assertEqual(result['week']['closed'], 0)
        self.assertEqual(result['loss_streak'], 3)
        self.assertEqual(result['status'], 'STOP')

    def test_profit_does_not_raise_the_limit(self):
        result = budget.evaluate(settled((30, 1, 100.0), (10, 1, -1)), NOW)
        self.assertEqual(result['today']['loss_used'], 0.0)
        self.assertEqual(result['today']['remaining'], 20.0)

    def test_drawdown_is_peak_to_trough(self):
        result = budget.evaluate(settled((50, 1, 5), (40, 1, -2), (30, 1, -3), (20, 1, 1), (10, 1, -1)), NOW,
                                 max_streak=10)
        self.assertEqual(result['max_drawdown_week'], 5.0)

    def test_next_stake_check_uses_the_smaller_remaining_budget(self):
        trades = settled((30, 1, -1), (20, 3, -3), (10, 9, 0.0))
        result = budget.evaluate(trades, NOW, daily_units=20, weekly_units=8, next_stake=5)
        self.assertEqual(result['today']['remaining'], 16.0)
        self.assertEqual(result['week']['remaining'], 4.0)
        self.assertEqual(result['next_stake']['room'], 4.0)
        self.assertFalse(result['next_stake']['allowed'])
        self.assertTrue(budget.evaluate(trades, NOW, daily_units=20, weekly_units=8,
                                        next_stake=4, max_streak=10,base_stake=1)['next_stake']['allowed'])

    def test_next_stake_is_never_allowed_after_stop(self):
        trades = settled((30, 1, -1), (20, 1, -1), (10, 1, -1))
        self.assertFalse(budget.evaluate(trades, NOW, next_stake=1)['next_stake']['allowed'])

    def test_invalid_arguments(self):
        for bad in (dict(daily_units=0), dict(weekly_units=float('nan')), dict(max_streak=0),
                    dict(max_streak=1.5), dict(utc_offset=99), dict(base_stake=-1),
                    dict(next_stake=float('inf'))):
            with self.assertRaises(ValueError, msg=bad):
                budget.evaluate(settled((1, 1, -1)), NOW, **bad)
        with self.assertRaises(ValueError):
            budget.evaluate([], float('nan'))


class DatabaseTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('''CREATE TABLE demo_orders(request_id INTEGER PRIMARY KEY,asset TEXT,direction TEXT,
            amount REAL,created REAL,horizon INTEGER,status TEXT,broker_id TEXT,entry REAL,exit REAL,
            profit REAL,closed REAL,payout REAL,reason TEXT)''')

    def order(self, status, amount, minutes, profit, closed=True):
        created = NOW - minutes * 60
        self.db.execute('INSERT INTO demo_orders(asset,amount,created,status,profit,closed) VALUES (?,?,?,?,?,?)',
                        ('EURUSD', amount, created, status, profit, created + 60 if closed else None))

    def test_only_closed_rows_with_a_result_count(self):
        self.order('CLOSED', 1, 50, -1)
        self.order('CLOSED', 1, 40, None)
        self.order('REJECTED', 1, 30, -1)
        self.order('OPEN', 3, 20, None, closed=False)
        self.order('INTENT', 9, 10, None, closed=False)
        result = budget.analyze(self.db, NOW)
        self.assertEqual(result['today']['closed'], 1)
        self.assertEqual(result['skipped_without_result'], 1)
        self.assertEqual((result['open_orders'], result['open_amount']), (2, 12.0))

    def test_missing_closed_time_is_unresolved_not_cash_at_creation_time(self):
        self.order('CLOSED', 1, 30, -1, closed=False)
        result=budget.analyze(self.db,NOW,base_stake=1,next_stake=1)
        self.assertEqual(result['today']['closed'],0)
        self.assertFalse(result['next_stake']['allowed'])
        self.assertIn('CLOSED_SETTLEMENT_TIME_UNVERIFIED',result['reason_codes'])

    def test_non_finite_and_non_positive_rows_remain_unresolved(self):
        self.order('CLOSED', 0, 30, -1)
        self.order('CLOSED', 1, 20, float('inf'))
        result=budget.analyze(self.db,NOW,base_stake=1,next_stake=1)
        self.assertEqual(result['status'],'STOP')
        self.assertFalse(result['next_stake']['allowed'])
        self.assertIsNone(result['unresolved']['total_reserved_virtual'])

    def test_missing_columns_are_an_error(self):
        other = sqlite3.connect(':memory:')
        self.addCleanup(other.close)
        other.execute('CREATE TABLE demo_orders(status TEXT)')
        with self.assertRaises(ValueError):
            budget.analyze(other, NOW)


class CommandLineTests(unittest.TestCase):
    def run_main(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = budget.main(list(args))
        return code, out.getvalue(), err.getvalue()

    def folder(self, rows):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        db = sqlite3.connect(Path(directory.name) / 'analysis.sqlite3')
        db.execute('CREATE TABLE demo_orders(status TEXT,amount REAL,created REAL,profit REAL,closed REAL)')
        db.executemany('INSERT INTO demo_orders VALUES (?,?,?,?,?)', rows)
        db.commit()
        db.close()
        return directory.name

    def test_json_ok_exit_zero(self):
        folder = self.folder([('CLOSED', 1, NOW - 600, -1, NOW - 540)])
        code, out, _ = self.run_main('--folder', folder, '--now', str(NOW))
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertEqual(data['status'], 'OK')
        self.assertFalse(data['executed_trade_profit'])

    def test_stop_returns_three_and_table_says_why(self):
        rows = [('CLOSED', 1, NOW - 600 * k, -1, NOW - 600 * k + 60) for k in (3, 2, 1)]
        code, out, _ = self.run_main('--folder', self.folder(rows), '--now', str(NOW), '--table', '--next-stake', '1')
        self.assertEqual(code, 3)
        self.assertIn('остановитесь', out)
        self.assertIn('серия проигрышей', out)
        self.assertIn('НЕЛЬЗЯ', out)

    def test_database_is_not_modified(self):
        folder = self.folder([('CLOSED', 1, NOW - 600, -1, NOW - 540)])
        path = Path(folder) / 'analysis.sqlite3'
        before = path.read_bytes()
        self.run_main('--folder', folder, '--now', str(NOW))
        self.assertEqual(path.read_bytes(), before)

    def test_errors(self):
        with tempfile.TemporaryDirectory() as empty:
            code, _, err = self.run_main('--folder', empty)
            self.assertEqual(code, 2)
            self.assertIn('not found', err)
        code, out, _ = self.run_main('--folder', self.folder([]), '--daily-limit', '0')
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)['error_code'], 'BUDGET_UNAVAILABLE')

    def test_no_data_exit_zero(self):
        code, out, _ = self.run_main('--folder', self.folder([]), '--now', str(NOW), '--table')
        self.assertEqual(code, 0)
        self.assertIn('нет закрытых', out)


if __name__ == '__main__':
    unittest.main()

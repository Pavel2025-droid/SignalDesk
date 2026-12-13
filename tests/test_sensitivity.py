import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from signaldesk import model_validation as mv
from signaldesk import sensitivity as sens

SCHEMA = '''
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,due REAL,
 entry_ts REAL,entry REAL,direction TEXT,status TEXT,exit REAL,outcome TEXT,model_version TEXT);
CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
'''
BASE = 1800000000
FALLING = [1.10, 0.90, 0.90] + [1.0] * 9          # 3/10 says put, 2/10 says call
RISING = [round(1.20 - 0.01 * k, 2) for k in range(12)]  # every pair says call


def add_signal(db, index, closes, direction, entry=1.0, exit_price=1.05, extra=(), asset='EURUSD'):
    """One verified forecast: completed minute bars, an entry at creation and an exit."""
    created = BASE + index * 1800
    minute = int(created // 60) * 60
    for offset, price in enumerate(closes, start=1):
        for ts in (minute - offset * 60 + 1, minute - offset * 60 + 59):
            db.execute("INSERT OR REPLACE INTO quotes VALUES (?,?,?,'stream',?)", (asset, ts, price, ts + .1))
    db.execute("INSERT OR REPLACE INTO quotes VALUES (?,?,?,'stream',?)", (asset, created, entry, created))
    db.execute("INSERT OR REPLACE INTO quotes VALUES (?,?,?,'stream',?)",
               (asset, created + 61, exit_price, created + 61.1))
    for offset, price in extra:
        db.execute("INSERT OR REPLACE INTO quotes VALUES (?,?,?,'stream',?)",
                   (asset, created + offset, price, created + offset))
    delta = exit_price - entry
    outcome = 'WIN' if (delta > 0) == (direction == 'call') else 'LOSS'
    db.execute("INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version)"
               " VALUES (?,?,?,?,?,?,?,'CLOSED',?,?,?)",
               (asset, mv.MODEL, created, created + 60, created, entry, direction, exit_price, outcome, mv.MODEL_VERSION))
    return created


class SensitivityBase(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.executescript(SCHEMA)
        self.addCleanup(self.db.close)
        self.db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)', ('EURUSD', BASE - 10_000, 92, 1, 1))

    def run_report(self, count, **kwargs):
        return sens.analyze(self.db, BASE + count * 1800 + 100, **kwargs)


class VariantTests(SensitivityBase):
    def fill(self):
        for index in range(3):
            add_signal(self.db, index, FALLING, 'put')
        for index in range(3, 5):
            add_signal(self.db, index, RISING, 'call')

    def test_baseline_replays_the_stored_directions(self):
        self.fill()
        report = self.run_report(5)
        self.assertEqual((report['verified_records'], report['cohort']), (5, 5))
        self.assertEqual((report['baseline_replay_mismatch'], report['dropped_incomplete_bars']), (0, 0))
        baseline = next(row for row in report['variants'] if row['baseline'])
        self.assertEqual((baseline['short'], baseline['long']), (3, 10))
        self.assertEqual((baseline['n'], baseline['wins']), (5, 2))
        self.assertEqual(baseline['agreement_with_baseline'], 1.0)

    def test_neighbouring_pair_changes_direction_on_the_same_prices(self):
        self.fill()
        rows = {(r['short'], r['long']): r for r in self.run_report(5)['variants']}
        self.assertEqual((rows[(2, 10)]['n'], rows[(2, 10)]['wins']), (5, 5))
        self.assertAlmostEqual(rows[(2, 10)]['agreement_with_baseline'], 2 / 5)
        for pair in ((4, 10), (3, 9), (3, 11), (4, 11), (3, 12)):
            self.assertEqual(rows[pair]['wins'], 2, pair)
            self.assertEqual(rows[pair]['agreement_with_baseline'], 1.0, pair)

    def test_each_pair_is_another_test_for_the_bound(self):
        self.fill()
        report = self.run_report(5)
        self.assertEqual({row['tests'] for row in report['variants']}, {7})
        for row in report['variants']:
            self.assertLessEqual(row['wilson_lower_adj'], row['wilson_lower'])
        narrow = self.run_report(5, variants=((3, 10), (2, 10)))
        self.assertEqual({row['tests'] for row in narrow['variants']}, {2})

    def test_break_even_uses_the_payout_in_force(self):
        self.fill()
        row = self.run_report(5)['variants'][0]
        self.assertAlmostEqual(row['mean_required_win_rate'], 1 / 1.92)
        self.assertEqual(row['payout_known'], 5)
        self.assertAlmostEqual(row['return_per_stake'], (2 * 0.92 - 3) / 5)
        self.assertAlmostEqual(row['win_rate_minus_required'], 2 / 5 - 1 / 1.92)

    def test_unknown_payout_is_not_counted_as_broken_even(self):
        self.db.execute('DELETE FROM asset_payout_events')
        self.fill()
        row = self.run_report(5)['variants'][0]
        self.assertEqual((row['n'], row['payout_known']), (5, 0))
        self.assertIsNone(row['mean_required_win_rate'])
        self.assertIsNone(row['clears_break_even_adj'])

    def test_deep_variant_missing_bars_does_not_change_the_reference_cohort(self):
        add_signal(self.db, 0, FALLING[:10], 'put')   # verifiable at 3/10, too short for 3/12
        add_signal(self.db, 1, FALLING, 'put')
        report = self.run_report(2)
        self.assertEqual((report['verified_records'], report['cohort'], report['dropped_incomplete_bars']), (2, 2, 1))
        baseline = next(row for row in report['variants'] if row['baseline'])
        deepest = next(row for row in report['variants'] if row['long'] == 12)
        self.assertEqual((baseline['n'], deepest['n'], deepest['changed_support_count']), (2, 1, 1))
        shallow = self.run_report(2, variants=((3, 10), (2, 10)))
        self.assertEqual(shallow['cohort'], 2)

    def test_an_incomplete_extra_bar_drops_the_record_for_deeper_pairs(self):
        # The frozen model only needs 10 complete bars; 3/12 needs two more.
        created = add_signal(self.db, 0, FALLING, 'put')
        stamp = int(created // 60) * 60 - 12 * 60
        self.db.execute('DELETE FROM quotes WHERE asset=? AND ts=?', ('EURUSD', stamp + 59))
        report = self.run_report(1)
        self.assertEqual((report['verified_records'], report['cohort'], report['dropped_incomplete_bars']), (1, 1, 1))

    def test_a_bar_that_ends_early_is_incomplete(self):
        created = add_signal(self.db, 0, FALLING, 'put')
        stamp = int(created // 60) * 60 - 12 * 60
        self.db.execute('UPDATE quotes SET ts=?,received=? WHERE asset=? AND ts=?',
                        (stamp + 30, stamp + 30.1, 'EURUSD', stamp + 59))
        report = self.run_report(1)
        self.assertEqual((report['cohort'], report['dropped_incomplete_bars']), (1, 1))

    def test_a_bar_that_starts_late_is_incomplete(self):
        created = add_signal(self.db, 0, FALLING, 'put')
        stamp = int(created // 60) * 60 - 12 * 60
        self.db.execute('UPDATE quotes SET ts=?,received=? WHERE asset=? AND ts=?',
                        (stamp + 20, stamp + 20.1, 'EURUSD', stamp + 1))
        report = self.run_report(1)
        self.assertEqual((report['cohort'], report['dropped_incomplete_bars']), (1, 1))

    def test_empty_database_gives_an_empty_report(self):
        report = self.run_report(0)
        self.assertEqual((report['verified_records'], report['cohort']), (0, 0))
        self.assertTrue(all(row['n'] == 0 and row['win_rate'] is None for row in report['variants']))
        self.assertIsNone(report['zero_delay_entry_agreement'])

    def test_sma_direction_ignores_a_flat_market(self):
        self.assertIsNone(sens.sma_direction([1.0] * 12, 3, 10))
        self.assertEqual(sens.sma_direction(RISING, 3, 10), 'call')
        self.assertEqual(sens.sma_direction(FALLING, 3, 10), 'put')


class DelayTests(SensitivityBase):
    def setUp(self):
        super().setUp()
        # Entry 1.00 at creation. Quotes at +3, +5 and +10 s move up; the original
        # exit at +61 s is 1.02, and later quotes give distinct duration exits.
        extra = ((3, 1.05), (5, 1.06), (10, 1.10), (64, 1.12), (66, 1.30), (71, 1.50))
        add_signal(self.db, 0, RISING, 'call', entry=1.0, exit_price=1.02, extra=extra)

    def cell(self, report, delay, expiry):
        return next(r for r in report['delays'] if r['delay_seconds'] == delay and r['expiry'] == expiry)

    def test_zero_delay_reproduces_the_stored_entry(self):
        report = self.run_report(1)
        self.assertEqual(report['zero_delay_entry_agreement'], 1.0)
        self.assertEqual((self.cell(report, 0, 'clock')['n'], self.cell(report, 0, 'clock')['wins']), (1, 1))
        self.assertEqual(self.cell(report, 0, 'duration')['wins'], 1)

    def test_clock_expiry_loses_when_the_entry_is_chased(self):
        report = self.run_report(1)
        for delay in (3, 5, 10):
            cell = self.cell(report, delay, 'clock')
            self.assertEqual((cell['n'], cell['wins']), (1, 0), delay)
            self.assertAlmostEqual(cell['return_per_stake'], -1.0)

    def test_duration_expiry_uses_a_fresh_exit_after_the_delayed_entry(self):
        report = self.run_report(1)
        for delay in (3, 5, 10):
            cell = self.cell(report, delay, 'duration')
            self.assertEqual((cell['n'], cell['wins']), (1, 1), delay)
            self.assertAlmostEqual(cell['return_per_stake'], 0.92)

    def test_stale_delayed_entry_is_unavailable_not_guessed(self):
        self.db.execute('DELETE FROM quotes WHERE asset=? AND ts>? AND ts<?', ('EURUSD', BASE, BASE + 61))
        report = self.run_report(1)
        cell = self.cell(report, 10, 'clock')
        self.assertEqual((cell['n'], cell['entry_unavailable']), (0, 1))
        self.assertIsNone(cell['win_rate'])
        self.assertEqual(self.cell(report, 3, 'clock')['n'], 1)   # created quote is only 3 s old

    def test_a_tie_after_the_delay_is_excluded_not_scored(self):
        self.db.execute('UPDATE quotes SET price=? WHERE asset=? AND ts=?', (1.02, 'EURUSD', BASE + 3))
        cell = self.cell(self.run_report(1), 3, 'clock')
        self.assertEqual((cell['n'], cell['ties']), (0, 1))
        self.assertIsNone(cell['win_rate'])

    def test_missing_duration_exit_is_counted_separately(self):
        self.db.execute('DELETE FROM quotes WHERE asset=? AND ts>=?', ('EURUSD', BASE + 62))
        cell = self.cell(self.run_report(1), 10, 'duration')
        self.assertEqual((cell['n'], cell['exit_unavailable']), (0, 1))

    def test_a_delayed_entry_never_uses_a_quote_that_had_not_arrived(self):
        # The +3 s quote arrives 2 s late, so at creation+3 the entry is still 1.00.
        self.db.execute('UPDATE quotes SET received=? WHERE asset=? AND ts=?', (BASE + 5, 'EURUSD', BASE + 3))
        cell = self.cell(self.run_report(1), 3, 'clock')
        self.assertEqual((cell['n'], cell['wins']), (1, 1))


class InputTests(unittest.TestCase):
    def test_variants_always_include_the_baseline(self):
        self.assertEqual(sens.parse_variants('4:11, 3:12'), ((3, 10), (4, 11), (3, 12)))
        self.assertEqual(sens.parse_variants('3:10,3:10'), ((3, 10),))

    def test_invalid_variants_are_rejected(self):
        for text in ('', '3', '3-10', '10:3', '3:3', '0:5', '3:99', 'a:b', '3:10,', '-1:5'):
            with self.assertRaises(ValueError, msg=text):
                sens.parse_variants(text)
        too_many = ','.join('1:%d' % value for value in range(2, 20))
        with self.assertRaises(ValueError):
            sens.parse_variants(too_many)

    def test_delays_are_sorted_and_always_include_zero(self):
        self.assertEqual(sens.parse_delays('10,3'), (0, 3, 10))
        for text in ('', 'x', '-1', '31', '2.5'):
            with self.assertRaises(ValueError, msg=text):
                sens.parse_delays(text)

    def test_evaluate_requires_the_reference_settings(self):
        with self.assertRaises(ValueError):
            sens.evaluate([], {}, {}, variants=((2, 10),), delays=(0,))
        with self.assertRaises(ValueError):
            sens.evaluate([], {}, {}, variants=sens.DEFAULT_VARIANTS, delays=(3,))


class CommandLineTests(unittest.TestCase):
    def make_folder(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = Path(folder.name) / 'analysis.sqlite3'
        db = sqlite3.connect(path)
        db.executescript(SCHEMA)
        db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)', ('EURUSD', BASE - 10_000, 92, 1, 1))
        add_signal(db, 0, FALLING, 'put')
        add_signal(db, 1, RISING, 'call')
        db.commit()
        db.close()
        return folder.name, path

    def call(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = sens.main(list(args))
        return code, out.getvalue(), err.getvalue()

    def test_json_report_is_read_only(self):
        folder, path = self.make_folder()
        before = path.read_bytes()
        code, out, _ = self.call('--folder', folder, '--now', str(BASE + 2 * 1800 + 100))
        self.assertEqual(code, 0)
        report = json.loads(out)
        self.assertEqual((report['state'], report['verified_records'], report['executed_trade_profit']),
                         ('ready', 2, False))
        self.assertEqual(path.read_bytes(), before)

    def test_table_output_names_the_baseline_and_the_delays(self):
        folder, _ = self.make_folder()
        code, out, _ = self.call('--folder', folder, '--now', str(BASE + 2 * 1800 + 100), '--table',
                                 '--variants', '2:10', '--delays', '5')
        self.assertEqual(code, 0)
        self.assertIn(' 3/10*', out)
        self.assertIn(' 2/10 ', out)
        self.assertIn('clock', out)
        self.assertIn('duration', out)

    def test_failures_are_reported_without_a_traceback(self):
        folder, _ = self.make_folder()
        code, out, err = self.call('--folder', folder + '/missing')
        self.assertEqual((code, out), (2, ''))
        self.assertIn('not found', err)
        code, out, _ = self.call('--folder', folder, '--variants', '10:3')
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)['error_code'], 'SENSITIVITY_UNAVAILABLE')
        code, out, _ = self.call('--folder', folder, '--window-days', '0')
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)['state'], 'unavailable')

    def test_broken_database_is_unavailable_not_empty(self):
        folder, path = self.make_folder()
        path.write_bytes(b'not a database' * 100)
        code, out, _ = self.call('--folder', folder)
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)['error_code'], 'SENSITIVITY_UNAVAILABLE')


if __name__ == '__main__':
    unittest.main()

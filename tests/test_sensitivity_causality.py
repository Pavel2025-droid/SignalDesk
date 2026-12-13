"""Causal quote, payout and cohort controls on synthetic in-memory ledgers."""
import unittest

from signaldesk import sensitivity as sens
from test_sensitivity import SensitivityBase, add_signal, BASE, RISING, FALLING


class FeedCausalityTests(unittest.TestCase):
    def test_negative_lag_is_never_an_entry(self):
        feed = sens.Feed([(10, 2, 9)], 100)
        self.assertIsNone(feed.entry_at(10))
        feed = sens.Feed([(9, 1, 9), (10, 2, 9)], 100)
        self.assertEqual(feed.entry_at(10), (9, 1, 9))

    def test_entry_receipt_and_source_timestamp_must_be_known(self):
        feed = sens.Feed([(10, 1, 11), (12, 2, 12)], 11)
        self.assertIsNone(feed.entry_at(10))
        self.assertEqual(feed.entry_at(11), (10, 1, 11))
        self.assertIsNone(feed.entry_at(12))
        self.assertTrue(all(row[0] <= 11 for row in feed.rows))

    def test_exact_five_second_lag_and_age_are_allowed(self):
        feed = sens.Feed([(10, 1, 15)], 100)
        self.assertEqual(feed.entry_at(15), (10, 1, 15))
        self.assertIsNone(feed.entry_at(15.0001))
        self.assertIsNone(sens.Feed([(10, 1, 15.0001)], 100).entry_at(15))

    def test_invalid_first_endpoint_cannot_be_replaced_by_later_good_quote(self):
        for receipt in (59, 66, 100):
            with self.subTest(receipt=receipt):
                feed = sens.Feed([(60, 2, receipt), (61, 3, 61)], 100)
                self.assertIsNone(feed.exit_after(60))

    def test_endpoint_receipt_after_asof_remains_an_explicit_failure(self):
        feed = sens.Feed([(60, 2, 62), (61, 3, 61)], 61)
        self.assertIsNone(feed.exit_after(60))
        self.assertIsNone(sens.Feed([(61, 3, 61)], 60).exit_after(60))
        self.assertIsNone(sens.Feed([(61, 3, 61)], 100).exit_after(101))

    def test_settlement_window_endpoint_is_inclusive_and_asof_is_strict(self):
        feed = sens.Feed([(65, 2, 65)], 65)
        self.assertEqual(feed.exit_after(60), (65, 2, 65))
        self.assertIsNone(feed.exit_after(60, asof=64.999))
        self.assertIsNone(sens.Feed([(65.001, 2, 65.001)], 100).exit_after(60))


class ScenarioCausalityTests(SensitivityBase):
    def cell(self, report, delay, expiry='clock'):
        return next(row for row in report['delays'] if row['delay_seconds'] == delay and row['expiry'] == expiry)

    def test_negative_lag_shifted_entry_uses_only_earlier_causal_quote(self):
        created = add_signal(self.db, 0, RISING, 'call', extra=((3, 2),))
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?', (created + 2, created + 3))
        row = self.cell(sens.analyze(self.db, created + 100), 3)
        self.assertEqual((row['n'], row['wins']), (1, 1))

    def test_duration_exit_after_analysis_time_is_not_scored(self):
        created = add_signal(self.db, 0, RISING, 'call', extra=((10, 1.1), (71, 1.5)))
        report = sens.analyze(self.db, created + 65)
        row = self.cell(report, 10, 'duration')
        self.assertEqual((row['n'], row['exit_unavailable'], row['changed_support_count']), (0, 1, 1))
        self.assertEqual(row['exclusions'], {'HORIZON_NOT_OBSERVED_ASOF': 1})
        self.assertFalse(row['support_complete'])
        self.assertFalse(report['full_reference_support'])
        self.assertEqual(self.cell(report, 0)['n'], report['verified_records'])

    def test_future_received_duration_endpoint_is_not_skipped(self):
        created = add_signal(self.db, 0, RISING, 'call', extra=((3, 1), (64, 2), (65, 3)))
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?', (created + 100, created + 64))
        report = sens.analyze(self.db, created + 65)
        row = self.cell(report, 3, 'duration')
        self.assertEqual((row['n'], row['exit_unavailable']), (0, 1))
        self.assertEqual(row['exclusions'], {'SETTLEMENT_UNAVAILABLE_ASOF': 1})
        self.assertEqual(self.cell(report, 0)['n'], 1)

    def test_unavailable_first_duration_endpoint_does_not_change_to_next_price(self):
        created = add_signal(self.db, 0, RISING, 'call', extra=((3, 1), (63, 2), (64, 3)))
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?', (created + 62, created + 63))
        row = self.cell(sens.analyze(self.db, created + 100), 3, 'duration')
        self.assertEqual(row['n'], 0)
        self.assertEqual(row['changed_support_count'], 1)

    def test_unknown_payout_period_is_not_backfilled_or_replaced_with_future_rate(self):
        created = add_signal(self.db, 0, RISING, 'call', extra=((3, 1), (5, 1), (10, 1)))
        for offset, rate in ((3, 0), (4, 80), (100, 100)):
            self.db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,1)', ('EURUSD', created + offset, rate, 1))
        report = sens.analyze(self.db, created + 70)
        row = self.cell(report, 3)
        self.assertEqual((row['n'], row['payout_known'], row['payout_unknown']), (1, 0, 1))
        self.assertIsNone(row['return_per_stake'])
        self.assertIsNone(row['clears_break_even_adj'])
        self.assertAlmostEqual(self.cell(report, 5)['return_per_stake'], .8)
        self.assertAlmostEqual(self.cell(report, 10)['return_per_stake'], .8)

    def test_unavailable_asset_payout_is_unknown_for_scenario_return(self):
        add_signal(self.db, 0, RISING, 'call')
        self.db.execute('UPDATE asset_payout_events SET available=0')
        row = next(row for row in self.run_report(1)['variants'] if row['baseline'])
        self.assertEqual(row['payout_unknown'], 1)
        self.assertIsNone(row['return_per_stake'])

    def test_zero_delay_mismatch_invalidates_full_reference_not_only_bad_record(self):
        created = add_signal(self.db, 0, RISING, 'call', entry=1.2, exit_price=1.4)
        self.db.execute("INSERT INTO quotes VALUES (?,?,?,'stream',?)", ('EURUSD', created - .5, 1.2, created - .5))
        self.db.execute('UPDATE predictions SET entry_ts=? WHERE created=?', (created - .5, created))
        self.db.execute('UPDATE quotes SET price=1.3 WHERE ts=?', (created,))
        add_signal(self.db, 1, RISING, 'call')
        report = self.run_report(2)
        self.assertEqual(report['verified_records'], 2)
        self.assertEqual(report['state'], 'unavailable')
        self.assertEqual(report['zero_delay_entry_mismatch'], 1)
        self.assertFalse(report['baseline_integrity_ok'])
        self.assertTrue(all(row['n'] == 0 and row['changed_support_count'] == 2
                            for row in report['variants'] + report['delays']))

    def test_deep_variant_missing_support_never_reduces_zero_delay_reference(self):
        add_signal(self.db, 0, FALLING[:10], 'put')
        add_signal(self.db, 1, FALLING, 'put')
        report = self.run_report(2)
        base = next(row for row in report['variants'] if row['baseline'])
        deep = next(row for row in report['variants'] if row['long'] == 12)
        self.assertEqual((report['cohort'], base['n'], self.cell(report, 0)['n']), (2, 2, 2))
        self.assertEqual((deep['n'], deep['changed_support_count']), (1, 1))
        self.assertEqual(deep['exclusions'], {'INCOMPLETE_VARIANT_BARS': 1})
        self.assertIsNone(deep['clears_break_even_adj'])

    def test_truncated_reference_is_unavailable_not_a_good_subset(self):
        add_signal(self.db, 0, RISING, 'call')
        add_signal(self.db, 1, RISING, 'call')
        report = self.run_report(2, max_predictions=1)
        self.assertEqual(report['state'], 'unavailable')
        self.assertEqual(report['error_code'], 'SENSITIVITY_RECORD_LIMIT')
        self.assertTrue(report['truncated'])
        self.assertEqual(report['variants'], [])

    def test_analyze_preserves_outer_progress_handler_and_writes_nothing(self):
        add_signal(self.db, 0, RISING, 'call')
        calls = []
        self.db.set_progress_handler(lambda: calls.append(1) or 0, 1)
        self.db.execute('PRAGMA query_only=ON')
        changes = self.db.total_changes
        report = self.run_report(1)
        prior = len(calls)
        self.db.execute('SELECT COUNT(*) FROM quotes').fetchone()
        self.assertGreater(len(calls), prior)
        self.assertEqual(self.db.total_changes, changes)
        self.assertEqual(report['state'], 'ready')
        self.assertEqual(report['asof'], BASE + 1900)

    def test_zero_delay_duration_preserves_the_exact_verified_endpoint(self):
        created = add_signal(self.db, 0, RISING, 'call')
        self.db.execute('UPDATE predictions SET due=?', (created + 60.0000005,))
        stamp = created + 60.00000025
        self.db.execute("INSERT INTO quotes VALUES (?,?,?,'stream',?)", ('EURUSD', stamp, .5, stamp))
        report = sens.analyze(self.db, created + 100)
        self.assertEqual(report['verified_records'], 1)
        for expiry in ('clock', 'duration'):
            self.assertEqual((self.cell(report, 0, expiry)['n'], self.cell(report, 0, expiry)['wins']), (1, 1))


class SummaryAndValidationTests(unittest.TestCase):
    def test_variable_payout_negative_return_cannot_pass_wr_threshold(self):
        outcomes = [(True, 70)] * 5700 + [(False, 100)] * 4300
        result = sens._summarize(outcomes)
        self.assertAlmostEqual(result['return_per_stake'], -.031)
        self.assertGreater(result['wilson_lower_adj'], result['mean_required_win_rate'])
        self.assertIsNone(result['clears_break_even_adj'])
        self.assertIsNone(result['win_rate_minus_required'])
        self.assertEqual(result['clears_break_even_reason'], 'VARIABLE_PAYOUT_NO_VALID_BOUND')

    def test_partial_or_unknown_support_cannot_be_declared_break_even(self):
        self.assertIsNone(sens._summarize([(True, 92)] * 100, expected_records=101)['clears_break_even_adj'])
        self.assertIsNone(sens._summarize([(True, 92)] * 100 + [(False, None)])['clears_break_even_adj'])

    def test_direct_api_validates_asof_and_bounded_settings(self):
        for options in (dict(asof=float('nan')), dict(asof=100, delays=(False,)),
                        dict(asof=100, variants=((True, 10), (3, 10))),
                        dict(asof=100, variants=((3, 31), (3, 10)))):
            with self.subTest(options=options), self.assertRaises(ValueError):
                sens.evaluate([], {}, {}, **options)


if __name__ == '__main__':
    unittest.main()

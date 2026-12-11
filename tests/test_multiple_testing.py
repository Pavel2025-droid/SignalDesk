import math
import unittest

from signaldesk.multiple_testing import Z95, bonferroni_z, break_even, wilson_lower_adjusted
from signaldesk.signal_selection import wilson_lower


class MultipleTestingTests(unittest.TestCase):
    def test_one_test_equals_the_uncorrected_bound(self):
        self.assertEqual(bonferroni_z(1), Z95)
        for wins, n in ((15, 30), (60, 100), (0, 30), (30, 30)):
            self.assertAlmostEqual(wilson_lower_adjusted(wins, n, 1), wilson_lower(wins, n))

    def test_more_candidates_lower_the_bound_monotonically(self):
        bounds = [wilson_lower_adjusted(66, 100, tests) for tests in (1, 2, 10, 30, 100)]
        self.assertEqual(bounds, sorted(bounds, reverse=True))
        self.assertLess(bounds[-1], bounds[0])

    def test_known_quantiles(self):
        self.assertAlmostEqual(bonferroni_z(2), 2.2414027, places=5)
        self.assertAlmostEqual(bonferroni_z(10), 2.8070337, places=5)

    def test_chance_winner_among_many_assets_does_not_clear_break_even(self):
        # 62 wins of 100 looks above the 52.1% bar alone but not among 40 candidates.
        self.assertGreater(wilson_lower_adjusted(62, 100, 1), break_even(92))
        self.assertLess(wilson_lower_adjusted(62, 100, 40), break_even(92))

    def test_break_even_values(self):
        self.assertAlmostEqual(break_even(92), 1 / 1.92)
        self.assertAlmostEqual(break_even(80), 1 / 1.8)
        self.assertAlmostEqual(break_even(100), 0.5)

    def test_invalid_inputs(self):
        for tests in (0, -1, 1.5, True, None, '3'):
            with self.assertRaises(ValueError):
                bonferroni_z(tests)
        for wins, n in ((-1, 10), (11, 10), (1.0, 10), (1, 10.0), (1, -1)):
            with self.assertRaises(ValueError):
                wilson_lower_adjusted(wins, n)
        self.assertIsNone(wilson_lower_adjusted(0, 0))
        for payout in (0, -5, math.nan, math.inf, '92', None):
            with self.assertRaises(ValueError):
                break_even(payout)


if __name__ == '__main__':
    unittest.main()

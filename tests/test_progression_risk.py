import math
import unittest

from signaldesk.staking import (LEGACY_PROGRESSION_STAKES, PROGRESSION_STAKES,
                                progression_risk, progression_warning)


def cycle_expectation(stakes, win_rate, payout):
    """Exactly enumerate a cycle that ends on the first win or after the last step."""
    expected_result = expected_staked = 0.0
    for step in range(len(stakes)):
        probability = (1 - win_rate) ** step * win_rate
        expected_result += probability * (-sum(stakes[:step]) + stakes[step] * payout)
        expected_staked += probability * sum(stakes[:step + 1])
    probability = (1 - win_rate) ** len(stakes)
    expected_result += probability * -sum(stakes)
    expected_staked += probability * sum(stakes)
    return expected_result, expected_staked


class ProgressionRiskTests(unittest.TestCase):
    def test_full_cycle_loss_for_both_profiles(self):
        self.assertEqual(progression_risk(1)['stakes'], PROGRESSION_STAKES)
        self.assertEqual(progression_risk(1)['full_cycle_loss'], 40)
        self.assertEqual(progression_risk(10)['stakes'], LEGACY_PROGRESSION_STAKES)
        self.assertEqual(progression_risk(10)['full_cycle_loss'], 400)

    def test_break_even_and_cycle_loss_probability(self):
        risk = progression_risk(1, 0.92)
        self.assertAlmostEqual(risk['break_even_win_rate'], 1 / 1.92)
        self.assertAlmostEqual(risk['full_cycle_loss_probability'], (1 - 1 / 1.92) ** 4)
        self.assertAlmostEqual(risk['expected_result_per_staked_unit'], 0.0)
        self.assertAlmostEqual(progression_risk(1, 1.0)['break_even_win_rate'], 0.5)

    def test_expected_result_per_staked_unit(self):
        risk = progression_risk(1, 0.92, win_rate=0.5)
        self.assertAlmostEqual(risk['expected_result_per_staked_unit'], -0.04)

    def test_progression_does_not_change_expectancy_per_staked_unit(self):
        for payout in (0.7, 0.85, 0.92):
            for win_rate in (0.4, 0.5, 0.55, 0.7):
                for stakes in (PROGRESSION_STAKES, LEGACY_PROGRESSION_STAKES):
                    result, staked = cycle_expectation(stakes, win_rate, payout)
                    self.assertAlmostEqual(result / staked, win_rate * payout - (1 - win_rate))

    def test_invalid_inputs_are_rejected(self):
        for base in (0, 5, 1.0, True, None):
            with self.assertRaises(ValueError):
                progression_risk(base)
        for payout in (0, -0.1, 1.5, math.nan, math.inf, '0.9', None):
            with self.assertRaises(ValueError):
                progression_risk(1, payout)
        for win_rate in (-0.1, 1.1, math.nan, '0.5'):
            with self.assertRaises(ValueError):
                progression_risk(1, 0.92, win_rate)

    def test_warning_names_the_exposure_and_the_limits_of_the_claim(self):
        text = progression_warning(1, 0.92)
        self.assertIn('1-3-9-27', text)
        self.assertIn('40 units', text)
        self.assertIn('52.1%', text)
        self.assertIn('DEMO only', text)
        self.assertIn('not evidence of an edge', text)
        self.assertIn('400 units', progression_warning(10, 0.92))


if __name__ == '__main__':
    unittest.main()

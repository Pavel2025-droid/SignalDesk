"""Financial interpretation regressions; synthetic orders, no network or private data."""
import unittest

from signaldesk.trade_report import financial_assessment


def order(**overrides):
    result=dict(status='CLOSED',amount=1,profit=.92,rule_version='v1',runtime_run_id='run1',conflict_reasons=[])
    result.update(overrides)
    return result


class FinancialAssessmentTests(unittest.TestCase):
    def test_sizing_can_hide_negative_unit_return_behind_positive_cash(self):
        report=financial_assessment([order(amount=100,profit=92),order(profit=-1),order(profit=-1)])
        self.assertEqual(report['turnover']['matched_recorded_profit'],90)
        self.assertAlmostEqual(report['unit_returns']['mean_per_one_unit_stake'],-.36)
        self.assertIn('POSITIVE_CASH_NEGATIVE_UNIT_RETURN',report['reason_codes'])
        self.assertIsNone(report['validated_strategy_edge'])

    def test_unknown_order_is_exposure_not_zero_return_or_observed_loss(self):
        report=financial_assessment([order(),order(status='UNKNOWN',amount=10,profit=None)])
        self.assertEqual(report['unit_returns']['n'],1)
        self.assertEqual(report['unresolved']['full_stake_loss_scenario_virtual'],10)
        self.assertAlmostEqual(report['unresolved']['closed_cash_after_full_stake_loss_scenario'],-9.08)
        self.assertIn('UNRESOLVED_LEDGER_EXPOSURE',report['reason_codes'])

    def test_unknown_or_conflicting_amount_never_produces_a_false_exposure_bound(self):
        for row in (order(status='OPEN',amount=None,profit=None),
                    order(status='CLOSED_CONFLICT',amount=1,profit=None,conflict_reasons=['amount_copy_conflict'])):
            with self.subTest(row=row):
                result=financial_assessment([row])
                self.assertEqual(result['unresolved']['unknown_stake_orders'],1)
                self.assertIsNone(result['unresolved']['full_stake_loss_scenario_virtual'])

    def test_invalid_stake_is_excluded_from_unit_returns_but_not_recorded_cash(self):
        for amount in (None,0,-1,float('inf'),True):
            with self.subTest(amount=amount):
                result=financial_assessment([order(amount=amount,profit=2)])
                self.assertEqual(result['unit_returns']['n'],0)
                self.assertEqual(result['unit_returns']['excluded'],1)
                self.assertEqual(result['unresolved']['orders'],0)
                self.assertIn('INCOMPLETE_UNIT_RETURN_COVERAGE',result['reason_codes'])

    def test_rejected_orders_are_not_assumed_open_and_empty_statistics_stay_unknown(self):
        result=financial_assessment([order(status='REJECTED',profit=None)])
        self.assertEqual(result['unresolved']['orders'],0)
        self.assertIsNone(result['unit_returns']['mean_per_one_unit_stake'])
        self.assertIsNone(result['turnover']['return_on_closed_staked_amount'])
        self.assertIsNone(result['account_currency'])

    def test_actual_profit_and_provenance_are_not_rewritten_with_constant_payout(self):
        result=financial_assessment([order(profit=.78,rule_version=None),order(profit=-1,runtime_run_id='run2')])
        self.assertAlmostEqual(result['unit_returns']['mean_per_one_unit_stake'],-.11)
        self.assertFalse(result['unit_returns']['payout_assumed'])
        self.assertIn('MODEL_VERSION_NOT_RECORDED',result['reason_codes'])
        self.assertIn('MIXED_RUNTIME_PROVENANCE',result['reason_codes'])


if __name__=='__main__':unittest.main()

"""Bonferroni-corrected Wilson bounds for choosing one item out of many.

Ranking many assets by an in-sample 95% Wilson lower bound lets chance produce
winners: with 30 assets about one is expected to clear the bound by luck alone.
The corrected bound divides the error rate by the number of candidates tested.
It is a conservative descriptive guard, not proof that an edge exists.
"""
from __future__ import annotations

import math
from statistics import NormalDist

Z95 = 1.959963984540054  # two-sided 95%, identical to the uncorrected bound


def bonferroni_z(tests):
    """Normal quantile for a two-sided 95% bound shared by ``tests`` candidates."""
    if type(tests) is not int or tests < 1:
        raise ValueError('The number of tests must be a positive integer')
    if tests == 1:
        return Z95
    return NormalDist().inv_cdf(1 - 0.025 / tests)


def wilson_lower_adjusted(wins, n, tests=1):
    """Lower Wilson bound at the Bonferroni-corrected confidence level."""
    if type(wins) is not int or type(n) is not int or n < 0 or not 0 <= wins <= n:
        raise ValueError('Wins and trials must be integers with 0 <= wins <= trials')
    if n == 0:
        return None
    z = bonferroni_z(tests)
    rate = wins / n
    return (rate + z * z / (2 * n) - z * math.sqrt(rate * (1 - rate) / n + z * z / (4 * n * n))) / (1 + z * z / n)


def break_even(payout_percent):
    """Win rate at which a fixed stake neither gains nor loses."""
    if type(payout_percent) not in (int, float) or not math.isfinite(payout_percent) or payout_percent <= 0:
        raise ValueError('Payout percent must be a positive finite number')
    return 1 / (1 + payout_percent / 100)

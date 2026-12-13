"""Payout in force when each forecast was made, and what it means for break-even.

The night database already appends every payout change to
``asset_payout_events``. Break-even depends on the payout at the moment of the
signal (92% needs 52.1% wins, 80% needs 55.6%), so a single global number hides
the real bar. This module joins closed forecasts to the last recorded payout
at formation and calculates a fixed-stake scenario. This is not executed-trade
profit. It never touches the frozen model protocol or any order.
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3
import sys

from .model_validation import MODEL
from .multiple_testing import break_even


def _number(value):
    return float(value) if type(value) in (int, float) and math.isfinite(value) else None


def load_events(db):
    """Per asset, time-ordered (timestamps, payouts, available flags)."""
    events = {}
    rows = db.execute('SELECT asset,ts,payout,available FROM asset_payout_events ORDER BY asset,ts').fetchall()
    for asset, ts, payout, available in rows:
        ts, payout = _number(ts), _number(payout)
        if ts is None:
            continue
        if payout is None or not 0 < payout <= 100:
            payout = None
        stamps, payouts, flags = events.setdefault(asset, ([], [], []))
        # A newer invalid quote invalidates the previous payout. Skipping it
        # would silently carry an old tradable rate through an unknown period.
        # Conflicting observations at one timestamp have no provable order.
        if stamps and stamps[-1] == ts:
            if (payouts[-1], flags[-1]) != (payout, available == 1):
                payouts[-1] = None
            continue
        stamps.append(ts)
        payouts.append(payout)
        flags.append(available == 1)
    return events


def payout_at(events, asset, ts):
    """Return (payout_percent, available) in force at ``ts`` or None if unknown."""
    entry = events.get(asset)
    if not entry or _number(ts) is None:
        return None
    index = bisect_right(entry[0], ts) - 1
    if index < 0 or entry[1][index] is None:
        return None
    return entry[1][index], entry[2][index]


def realized_by_payout(db, since=None, until=None, model=MODEL, asset=None):
    """Forecast outcome scenario at each recorded payout, never broker PnL.

    SQLite read/schema failures propagate to the caller instead of reporting
    an apparently valid empty cohort. Invalid or conflicting payouts are unknown.
    """
    if ((since is not None and _number(since) is None)
            or (until is not None and _number(until) is None)
            or (since is not None and until is not None and since > until)):
        raise ValueError('A finite, ordered time window is required')
    events = load_events(db)
    query = '''SELECT asset,created,outcome FROM predictions
        WHERE model=? AND status='CLOSED' AND outcome IN ('WIN','LOSS')'''
    params = [model]
    if asset is not None:
        query += ' AND asset=?'
        params.append(asset)
    if since is not None:
        query += ' AND created>=?'
        params.append(since)
    if until is not None:
        query += ' AND created<=?'
        params.append(until)
    rows = db.execute(query + ' ORDER BY created', params).fetchall()
    known = wins = unknown = unavailable = 0
    payout_sum = required_sum = result_sum = 0.0
    for row_asset, created, outcome in rows:
        found = payout_at(events, row_asset, created)
        if found is None:
            unknown += 1
            continue
        payout, available = found
        if not available:
            unavailable += 1
        known += 1
        won = outcome == 'WIN'
        wins += won
        payout_sum += payout
        required_sum += break_even(payout)
        result_sum += payout / 100 if won else -1.0
    summary = dict(state='ready', return_basis='CLOSED_FORECAST_FIXED_STAKE_SCENARIO',
                   executed_trade_profit=False,
                   label_evidence='stored_labels_not_independently_replayed',
                   time_filter_scope='forecast_formation_times_current_stored_labels_not_historical_asof',
                   aggregate_threshold_scope='descriptive_mean_of_individual_thresholds_not_variable_payout_EV_test',
                   win_rate_minus_required_is_profitability_test=False,
                   model=model, asset=asset, closed_decisive=len(rows), with_known_payout=known,
                   payout_unknown=unknown, asset_unavailable_at_signal=unavailable,
                   wins=wins, win_rate=wins / known if known else None,
                   mean_payout_percent=payout_sum / known if known else None,
                   mean_required_win_rate=required_sum / known if known else None,
                   realized_return_per_stake=result_sum / known if known else None)
    summary['payout_coverage']=known/len(rows) if rows else None
    summary['cohort_complete_for_payout_scenario']=bool(rows) and unknown==0 and unavailable==0
    if known:
        summary['win_rate_minus_required'] = summary['win_rate'] - summary['mean_required_win_rate']
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description='Forecast return scenario at recorded payouts (read-only, not broker profit).')
    parser.add_argument('--folder', required=True, help='folder that holds analysis.sqlite3')
    parser.add_argument('--since', type=float)
    parser.add_argument('--until', type=float)
    args = parser.parse_args(argv)
    path = Path(args.folder) / 'analysis.sqlite3'
    if not path.is_file():
        print('analysis.sqlite3 not found', file=sys.stderr)
        return 2
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=10)) as db:
            db.execute('BEGIN')
            print(json.dumps(realized_by_payout(db, args.since, args.until), ensure_ascii=False, indent=2))
    except (sqlite3.Error, OSError, ValueError):
        print(json.dumps(dict(state='unavailable', error_code='PAYOUT_HISTORY_UNAVAILABLE')))
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())

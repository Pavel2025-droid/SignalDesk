"""Read-only sensitivity of verified forecasts to entry delay and neighbouring SMA pairs.

Two questions the frozen protocol cannot answer by itself:

* Entry delay. A Telegram signal reaches a person some seconds after formation.
  Each verified forecast is re-priced with an entry ``delay`` seconds later (last
  quote already received at that moment, at most 5 s old). Two expiry rules are
  shown because platforms differ: ``clock`` keeps the original exit time (a
  shorter hold) and ``duration`` holds a full 60 s from the delayed entry.
* Neighbouring parameters. The direction of every verified signal moment is
  recomputed for other (short, long) SMA pairs from the same stored stream and
  scored against the same entry and exit prices. Every extra pair is another
  test, so the Wilson bound is corrected by the number of pairs compared.

This is a diagnostic, not a strategy search and not executed-trade profit. The
signal moments were chosen by the frozen model and its asset selection, so a
neighbour that "wins" here has not been validated on new data. Nothing is
written and the frozen model parameters are never changed.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from contextlib import closing
import json
import hashlib
import math
import sqlite3
import sys
import time
from pathlib import Path

from .model_validation import MODEL, MODEL_PARAMETERS, number, replay_predictions
from .multiple_testing import break_even, wilson_lower_adjusted
from .payout_history import load_events, payout_at

BASELINE = (MODEL_PARAMETERS['short'], MODEL_PARAMETERS['long'])
DEFAULT_VARIANTS = (BASELINE, (2, 10), (4, 10), (3, 9), (3, 11), (4, 11), (3, 12))
DEFAULT_DELAYS = (0, 3, 5, 10)
EXPIRY_MODES = ('clock', 'duration')
MAX_VARIANTS = 12
MAX_DELAY = 30
MAX_LONG = 30
DEFAULT_MAX_PREDICTIONS = 5000
MAX_PREDICTIONS = 50000
MAX_QUOTE_AGE = MODEL_PARAMETERS['entry_max_age']
HORIZON = MODEL_PARAMETERS['horizon']
SETTLEMENT_WINDOW = MODEL_PARAMETERS['settlement_window']
MAX_RECEIVE_LAG = MODEL_PARAMETERS['max_receive_lag']
MIN_SEPARATION = MODEL_PARAMETERS['minimum_relative_separation']
NOTES = (
    'Diagnostic only: not executed-trade profit and not a validated strategy.',
    'Signal moments were chosen by the frozen model; neighbours are scored on the same moments and prices.',
    'wilson_lower_adj divides the 95% error rate by the number of SMA pairs compared (Bonferroni).',
    'clears_break_even_adj is descriptive only, and is unavailable for variable payouts or incomplete support.',
    'Variable payouts need a bound on payout-weighted returns; mean per-row break-even is not that bound.',
    'cohort is the full verified reference; each scenario reports exclusions and changed support separately.',
    'Entry delay uses the last quote received by creation+delay and at most 5 s old.',
    'expiry=clock keeps the original exit time, so the hold is shorter by the delay; '
    'expiry=duration holds 60 s from the delayed entry.',
)


class Feed:
    """Stream quotes (ts, price, received) of one asset, with the model's bar rule."""

    def __init__(self, rows, asof):
        if number(asof) is None:
            raise ValueError('A finite feed as-of time is required')
        self.asof = asof
        self.rows = sorted(tuple(row) for row in rows
                           if len(row) == 3 and all(number(value) is not None for value in row)
                           and row[1] > 0 and row[0] <= asof)
        self.times = [row[0] for row in self.rows]
        self.bars = defaultdict(list)
        for row in self.rows:
            if 0 <= row[2] - row[0] <= MAX_RECEIVE_LAG:
                self.bars[int(row[0] // 60) * 60].append(row)

    def closes(self, created, count, asof=None):
        """Closes of the last ``count`` completed minutes, newest first, or None."""
        limit = self.asof if asof is None else min(self.asof, asof)
        if number(created) is None or created > limit:
            return None
        minute = int(created // 60) * 60
        closes = []
        for offset in range(1, count + 1):
            stamp = minute - offset * 60
            known = [row for row in self.bars.get(stamp, ()) if row[2] <= created]
            if len(known) < 2 or known[0][0] > stamp + 10 or known[-1][0] < stamp + 50:
                return None
            closes.append(known[-1][1])
        return closes

    def entry_at(self, moment, asof=None):
        """Latest quote already received at ``moment`` and not older than 5 s."""
        limit = self.asof if asof is None else min(self.asof, asof)
        if number(moment) is None or moment > limit:
            return None
        index = bisect_right(self.times, moment) - 1
        while index >= 0 and moment - self.times[index] <= MAX_QUOTE_AGE:
            row = self.rows[index]
            if row[0] <= row[2] <= moment and row[2] - row[0] <= MAX_RECEIVE_LAG:
                return self.rows[index]
            index -= 1
        return None

    def exit_after(self, due, asof=None):
        """First quote at or after ``due`` within the settlement window, received in time."""
        limit = self.asof if asof is None else min(self.asof, asof)
        if number(due) is None or due > limit:
            return None
        index = bisect_left(self.times, due)
        if index >= len(self.rows) or self.rows[index][0] > due + SETTLEMENT_WINDOW:
            return None
        row = self.rows[index]
        # Do not skip an invalid first endpoint in favour of a later good one.
        return row if row[0] <= row[2] <= min(limit, due + SETTLEMENT_WINDOW) and row[2]-row[0] <= MAX_RECEIVE_LAG else None


def sma_direction(closes, short, long):
    """The frozen model's rule for any pair: None when the averages are too close."""
    short_mean, long_mean = sum(closes[:short]) / short, sum(closes[:long]) / long
    if abs(short_mean - long_mean) / long_mean < MIN_SEPARATION:
        return None
    return 'call' if short_mean > long_mean else 'put'


def _summarize(outcomes, tests=1, expected_records=None):
    """Summarize (won, payout_percent_or_None) pairs for decisive forecasts."""
    n = len(outcomes)
    wins = sum(1 for won, _ in outcomes if won)
    known = [(won, payout) for won, payout in outcomes if payout is not None]
    known_wins = sum(1 for won, _ in known if won)
    required = sum(break_even(payout) for _, payout in known) / len(known) if known else None
    known_rate = known_wins / len(known) if known else None
    adjusted_known = wilson_lower_adjusted(known_wins, len(known), tests) if known else None
    constant = bool(known) and len({payout for _, payout in known}) == 1
    expected_records = n if expected_records is None else expected_records
    reason = ('NO_DECISIVE_OUTCOMES' if not n else 'INCOMPLETE_DECISIVE_SUPPORT' if n != expected_records
              else 'UNKNOWN_PAYOUT' if len(known) != n else 'VARIABLE_PAYOUT_NO_VALID_BOUND' if not constant
              else 'CONSTANT_PAYOUT_WILSON_DESCRIPTIVE')
    clears = adjusted_known > required if reason == 'CONSTANT_PAYOUT_WILSON_DESCRIPTIVE' else None
    return dict(
        n=n, wins=wins, win_rate=wins / n if n else None,
        wilson_lower=wilson_lower_adjusted(wins, n, 1) if n else None,
        wilson_lower_adj=wilson_lower_adjusted(wins, n, tests) if n else None, tests=tests,
        payout_known=len(known), payout_unknown=n-len(known), mean_required_win_rate=required,
        win_rate_minus_required=known_rate - required if constant else None,
        return_per_stake=sum(payout / 100 if won else -1.0 for won, payout in known) / len(known) if known else None,
        return_basis='KNOWN_PAYOUT_DECISIVE_FORECASTS_ONLY',
        clears_break_even_adj=clears, clears_break_even_reason=reason,
        clears_break_even_method='CONSTANT_PAYOUT_BERNOULLI_ONLY' if constant else None)


def _payout(events, asset, moment, asof):
    if moment > asof:
        return None
    found = payout_at(events, asset, moment)
    return found[0] if found and found[1] else None


def _settings(variants, delays, asof):
    if number(asof) is None:
        raise ValueError('A finite analysis as-of time is required')
    if not isinstance(variants, (tuple, list)) or not 1 <= len(variants) <= MAX_VARIANTS:
        raise ValueError('A bounded list of SMA variants is required')
    pairs = []
    for pair in variants:
        if (not isinstance(pair, (tuple, list)) or len(pair) != 2 or
                any(type(value) is not int for value in pair) or not 1 <= pair[0] < pair[1] <= MAX_LONG):
            raise ValueError('A variant needs bounded integer short/long periods')
        pairs.append(tuple(pair))
    if len(set(pairs)) != len(pairs) or BASELINE not in pairs:
        raise ValueError('Unique variants including the baseline pair are required')
    if (not isinstance(delays, (tuple, list)) or not 1 <= len(delays) <= MAX_DELAY+1 or
            any(type(value) is not int or not 0 <= value <= MAX_DELAY for value in delays) or
            len(set(delays)) != len(delays) or 0 not in delays):
        raise ValueError('Unique bounded integer delays including zero are required')
    return tuple(pairs), tuple(delays)


def _support(expected, outcomes, ties, exclusions):
    supported = len(outcomes) + ties
    return dict(expected_records=expected, supported_records=supported,
                changed_support_count=expected-supported, support_complete=supported == expected,
                exclusions=dict(sorted(exclusions.items())))


def reference_fingerprint(records):
    """Identity of the full verified cohort, for source-bound report checks."""
    fields = ('asset', 'model', 'model_version', 'created', 'due', 'entry_ts',
              'entry', 'direction', 'verified_exit', 'exit_ts', 'verified_outcome')
    rows = [tuple(record.get(field) for field in fields) for record in records]
    try:
        packed = sorted(json.dumps(row, separators=(',', ':'), ensure_ascii=False, allow_nan=False) for row in rows)
    except (TypeError, ValueError):
        raise ValueError('Reference identity contains unsupported metadata') from None
    return hashlib.sha256(('\n'.join(packed)).encode('utf-8')).hexdigest()


def evaluate(records, feeds, events, variants=DEFAULT_VARIANTS, delays=DEFAULT_DELAYS, *, asof=None, budget_check=None):
    """Score verified records under delayed entries and neighbouring SMA pairs."""
    variants, delays = _settings(variants, delays, asof)
    check = budget_check or (lambda: None)
    expected = len(records)
    audit = Counter()
    entry_matches = good_reference = 0
    for record in records:
        check()
        feed = feeds.get(record['asset'])
        closes = feed.closes(record['created'], BASELINE[1], asof) if feed else None
        entry = feed.entry_at(record['created'], asof) if feed else None
        exit_quote = feed.exit_after(record['due'], asof) if feed else None
        direction_ok = closes is not None and sma_direction(closes, *BASELINE) == record['direction']
        entry_ok = bool(entry and math.isclose(entry[1], record['entry'], rel_tol=1e-10, abs_tol=1e-12))
        exit_ok = bool(exit_quote and math.isclose(exit_quote[0], record['exit_ts'], rel_tol=0, abs_tol=1e-6)
                       and math.isclose(exit_quote[1], record['verified_exit'], rel_tol=1e-10, abs_tol=1e-12))
        audit['BASELINE_DIRECTION_MISMATCH'] += not direction_ok
        audit['ZERO_DELAY_ENTRY_MISMATCH'] += not entry_ok
        audit['BASELINE_EXIT_MISMATCH'] += not exit_ok
        entry_matches += entry_ok
        good_reference += direction_ok and entry_ok and exit_ok
    integrity = good_reference == expected
    variant_rows, dropped_records = [], set()
    for pair in variants:
        outcomes, ties, no_signal, agrees, exclusions = [], 0, 0, 0, Counter()
        for index, record in enumerate(records):
            check()
            if not integrity:
                exclusions['REFERENCE_INTEGRITY_FAILURE'] += 1
                continue
            feed = feeds[record['asset']]
            closes = feed.closes(record['created'], pair[1], asof)
            if closes is None:
                dropped_records.add(index)
                exclusions['INCOMPLETE_VARIANT_BARS'] += 1
                continue
            direction = sma_direction(closes, *pair)
            delta = record['verified_exit'] - record['entry']
            if direction is None:
                no_signal += 1
                exclusions['NO_VARIANT_SIGNAL'] += 1
            elif delta == 0:
                ties += 1
            else:
                outcomes.append(((delta > 0) == (direction == 'call'),
                                 _payout(events, record['asset'], record['created'], asof)))
                agrees += direction == record['direction']
        scored = len(outcomes)
        variant_rows.append(dict(short=pair[0], long=pair[1], baseline=pair == BASELINE,
                                 ties=ties, no_signal=no_signal,
                                 agreement_with_baseline=agrees / scored if scored else None,
                                 **_support(expected, outcomes, ties, exclusions),
                                 **_summarize(outcomes, len(variants), expected)))
    delay_rows = []
    for expiry in EXPIRY_MODES:
        for delay in delays:
            outcomes, ties, no_entry, no_exit = [], 0, 0, 0
            exclusions = Counter()
            for record in records:
                check()
                if not integrity:
                    exclusions['REFERENCE_INTEGRITY_FAILURE'] += 1
                    continue
                feed = feeds[record['asset']]
                moment = record['created'] + delay
                entry = feed.entry_at(moment, asof)
                if entry is None:
                    no_entry += 1
                    exclusions['ENTRY_AFTER_ASOF' if moment > asof else 'ENTRY_UNAVAILABLE'] += 1
                    continue
                if expiry == 'clock':
                    exit_price = record['verified_exit']
                else:
                    # Preserve the frozen endpoint exactly at delay=0, including
                    # the protocol's permitted sub-microsecond horizon rounding.
                    due = record['due'] + delay
                    exit_quote = feed.exit_after(due, asof)
                    if exit_quote is None:
                        no_exit += 1
                        exclusions['HORIZON_NOT_OBSERVED_ASOF' if due > asof else 'SETTLEMENT_UNAVAILABLE_ASOF'] += 1
                        continue
                    exit_price = exit_quote[1]
                move = exit_price - entry[1]
                if move == 0:
                    ties += 1
                    continue
                outcomes.append(((move > 0) == (record['direction'] == 'call'),
                                 _payout(events, record['asset'], moment, asof)))
            delay_rows.append(dict(delay_seconds=delay, expiry=expiry, ties=ties,
                                   entry_unavailable=no_entry, exit_unavailable=no_exit,
                                   **_support(expected, outcomes, ties, exclusions), **_summarize(outcomes, 1, expected)))
    all_rows = variant_rows + delay_rows
    return dict(state='ready' if integrity else 'unavailable',
                error_code=None if integrity else 'SENSITIVITY_BASELINE_MISMATCH',
                detail=None if integrity else 'The frozen reference failed full-cohort replay; no scenarios were scored.',
                asof=asof, reference_count=expected, cohort=expected, baseline_integrity_ok=integrity,
                baseline_support_count=good_reference,
                full_reference_support=integrity and all(row['support_complete'] for row in all_rows),
                full_payout_support=integrity and all(row['support_complete'] and row['payout_known'] == row['n'] for row in all_rows),
                dropped_incomplete_bars=len(dropped_records),
                baseline_replay_mismatch=audit['BASELINE_DIRECTION_MISMATCH'], baseline_exclusions=dict(audit),
                zero_delay_entry_checked_count=expected, zero_delay_entry_match_count=entry_matches,
                zero_delay_entry_mismatch=expected-entry_matches,
                zero_delay_entry_agreement=entry_matches / expected if expected else None,
                variants=variant_rows, delays=delay_rows)


def load_feeds(db, records, deepest, delays, *, asof, budget_check=None):
    """Stream quotes covering every record's bars, delayed entry and settlement."""
    if (number(asof) is None or type(deepest) is not int or not 1 <= deepest <= MAX_LONG or not delays
            or any(type(delay) is not int or not 0 <= delay <= MAX_DELAY for delay in delays)):
        raise ValueError('Bounded feed periods, delays and a finite as-of time are required')
    spans = {}
    for record in records:
        first, last = spans.get(record['asset'], (record['created'], record['due']))
        spans[record['asset']] = (min(first, record['created']), max(last, record['due']))
    feeds = {}
    for asset, (first, last) in spans.items():
        if budget_check: budget_check()
        start = int(first // 60) * 60 - (deepest + 1) * 60
        end = min(asof, last + max(delays) + SETTLEMENT_WINDOW)
        # Retain future-received rows up to this source timestamp bound: the
        # first settlement endpoint must fail, not disappear in favour of a
        # later convenient endpoint. Feed methods enforce receipt causality.
        rows = db.execute("SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream' "
                          "AND ts BETWEEN ? AND ? ORDER BY ts", (asset, start, end)).fetchall()
        if budget_check: budget_check()
        feeds[asset] = Feed(rows, asof)
    return feeds


def analyze(db, now, window_seconds=7 * 86400, asset=None, variants=DEFAULT_VARIANTS, delays=DEFAULT_DELAYS,
            *, max_predictions=DEFAULT_MAX_PREDICTIONS, budget_check=None):
    """Full read-only report for the verified records of the frozen model."""
    variants, delays = _settings(variants, delays, now)
    if number(window_seconds) is None or window_seconds <= 0:
        raise ValueError('A positive finite analysis window is required')
    if type(max_predictions) is not int or not 1 <= max_predictions <= MAX_PREDICTIONS:
        raise ValueError('A bounded positive integer prediction limit is required')
    if budget_check: budget_check()
    replay = replay_predictions(db, now, asset, window_seconds, max_predictions=max_predictions)
    if replay['truncated'] or replay['excluded'].get('SOURCE_SCHEMA_UNSUPPORTED'):
        return dict(state='unavailable', error_code='SENSITIVITY_RECORD_LIMIT' if replay['truncated'] else 'SENSITIVITY_SOURCE_SCHEMA',
                    detail='The full reference cannot be evaluated; no selected subset is reported.',
                    evaluated_at=now, asof=now, verified_records=len(replay['records']),
                    excluded=replay['excluded'], truncated=replay['truncated'],
                    examined=replay['examined'], max_predictions=max_predictions,
                    executed_trade_profit=False, baseline_integrity_ok=False, full_reference_support=False,
                    variants=[], delays=[])
    records = replay['records']
    events = load_events(db)
    feeds = load_feeds(db, records, max(long for _, long in variants), delays, asof=now, budget_check=budget_check)
    report = evaluate(records, feeds, events, variants, delays, asof=now, budget_check=budget_check)
    return dict(model=MODEL, asset=asset, window_seconds=window_seconds,
                evaluated_at=now, verified_records=len(records), excluded=replay['excluded'],
                executed_trade_profit=False, max_predictions=max_predictions, truncated=False,
                reference_identity_sha256=reference_fingerprint(records),
                reference_rule='ALL_REPLAY_VERIFIED_RECORDS_IN_WINDOW',
                reference_model_versions=dict(Counter(record.get('model_version') or 'UNREGISTERED' for record in records)),
                notes=list(NOTES), **report)


def parse_variants(text):
    pairs = []
    for part in text.split(','):
        short, separator, long = part.strip().partition(':')
        if not separator or not short.isdecimal() or not long.isdecimal():
            raise ValueError('Variants look like 3:10,4:11')
        pair = (int(short), int(long))
        if not 1 <= pair[0] < pair[1] <= MAX_LONG:
            raise ValueError('A variant needs 1 <= short < long <= %d' % MAX_LONG)
        if pair not in pairs:
            pairs.append(pair)
    if BASELINE not in pairs:
        pairs.insert(0, BASELINE)
    if len(pairs) > MAX_VARIANTS:
        raise ValueError('At most %d SMA pairs per report' % MAX_VARIANTS)
    return tuple(pairs)


def parse_delays(text):
    values = []
    for part in text.split(','):
        part = part.strip()
        if not part.isdecimal() or int(part) > MAX_DELAY:
            raise ValueError('Delays are whole seconds from 0 to %d' % MAX_DELAY)
        if int(part) not in values:
            values.append(int(part))
    if 0 not in values:
        values.insert(0, 0)
    return tuple(sorted(values))


def _percent(value):
    return '   -  ' if value is None else '%5.1f%%' % (100 * value)


def render_table(report):
    """Plain-text rendering of an ``analyze`` report."""
    if report.get('state') != 'ready':
        return 'Sensitivity unavailable: %s. %s' % (report.get('error_code'), report.get('detail', ''))
    lines = ['Signal Desk sensitivity (%s): %d verified, cohort %d, dropped %d, baseline replay mismatch %d' % (
        report['model'], report['verified_records'], report['cohort'],
        report['dropped_incomplete_bars'], report['baseline_replay_mismatch']), '',
        'SMA pair     n  win    required  diff    bound(adj)  clears  agrees  missing support']
    for row in report['variants']:
        clears = {None: ' - ', True: 'yes', False: 'no '}[row['clears_break_even_adj']]
        lines.append('%2d/%-2d%s %6d %s %s  %s  %s    %s   %s  %d' % (
            row['short'], row['long'], '*' if row['baseline'] else ' ', row['n'], _percent(row['win_rate']),
            _percent(row['mean_required_win_rate']), _percent(row['win_rate_minus_required']),
            _percent(row['wilson_lower_adj']), clears, _percent(row['agreement_with_baseline']),row['changed_support_count']))
    lines += ['', 'Entry delay   expiry       n  win    required  diff    return/stake  no entry  no exit  missing support']
    for row in report['delays']:
        edge = '   -  ' if row['return_per_stake'] is None else '%+6.3f' % row['return_per_stake']
        lines.append('%3d s        %-8s %6d %s %s  %s   %s       %d       %d       %d' % (
            row['delay_seconds'], row['expiry'], row['n'], _percent(row['win_rate']),
            _percent(row['mean_required_win_rate']), _percent(row['win_rate_minus_required']),
            edge, row['entry_unavailable'],row['exit_unavailable'],row['changed_support_count']))
    return '\n'.join(lines + ['', '* baseline. ' + ' '.join(report['notes'][:2])])


def main(argv=None):
    parser = argparse.ArgumentParser(description='Sensitivity of verified forecasts to entry delay and SMA pairs (read-only).')
    parser.add_argument('--folder', required=True, help='folder that holds analysis.sqlite3')
    parser.add_argument('--window-days', type=float, default=7)
    parser.add_argument('--asset')
    parser.add_argument('--variants', default=','.join('%d:%d' % pair for pair in DEFAULT_VARIANTS))
    parser.add_argument('--delays', default=','.join(map(str, DEFAULT_DELAYS)))
    parser.add_argument('--now', type=float, help='Unix UTC time of the evaluation (default: now)')
    parser.add_argument('--table', action='store_true', help='print a text table instead of JSON')
    parser.add_argument('--max-predictions', type=int, default=DEFAULT_MAX_PREDICTIONS,
                        help='fail closed if the reference exceeds this bound (at most 50000)')
    parser.add_argument('--query-budget-seconds', type=float, default=5,
                        help='maximum local analysis time, 0..60 seconds; no network calls')
    args = parser.parse_args(argv)
    path = Path(args.folder) / 'analysis.sqlite3'
    if not path.is_file():
        print('analysis.sqlite3 not found', file=sys.stderr)
        return 2
    try:
        variants, delays = parse_variants(args.variants), parse_delays(args.delays)
        now = time.time() if args.now is None else args.now
        if number(now) is None or number(args.window_days) is None or args.window_days <= 0:
            raise ValueError('A finite time and a positive window are required')
        if number(args.query_budget_seconds) is None or not 0 < args.query_budget_seconds <= 60:
            raise ValueError('A positive analysis time budget up to 60 seconds is required')
        deadline = time.monotonic() + args.query_budget_seconds
        def check_budget():
            if time.monotonic() >= deadline:
                raise ValueError('Analysis time budget exceeded')
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=10)) as db:
            db.execute('PRAGMA query_only=ON')
            db.set_progress_handler(lambda:int(time.monotonic() >= deadline),1000)
            db.execute('BEGIN')
            report = analyze(db, now, args.window_days * 86400, args.asset, variants, delays,
                             max_predictions=args.max_predictions,budget_check=check_budget)
    except (sqlite3.Error, OSError, ValueError) as error:
        print(json.dumps(dict(state='unavailable', error_code='SENSITIVITY_UNAVAILABLE',
                              detail=str(error) if isinstance(error, ValueError) else None)))
        return 2
    print(render_table(report) if args.table else json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report['state'] == 'ready' else 2


if __name__ == '__main__':
    sys.exit(main())

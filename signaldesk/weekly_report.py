"""Bounded, read-only EV diagnostics for a prospectively registered model.

One hypothetical fixed stake returns WIN=payout/100, LOSS=-1, TIE=0. This is
neither account PnL nor permission to trade. No WR/average-break-even EV test.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
import sys
import time

from . import budget, sensitivity
from .model_validation import (MODEL, MODEL_VERSION, PARAMETERS_HASH, REPLAY_RULE_VERSION,
                               number, replay_predictions)
from .atomic_files import atomic_write_text as _atomic_write
from .payout_history import load_events, payout_at

DAY = 86400
WEEK = 7 * DAY
TARGET_SAMPLES = 2500
MIN_DAYS = 28
MIN_BLOCKS = 28
POSITIVE_WEEKS = 2 / 3
ALPHA = .05
MAX_PREDICTIONS = 5000
MAX_PREDICTIONS_CAP = 50000
BOUND_METHOD = 'weighted_joint_UTC_day_block_Hoeffding_Bonferroni_v1'
ASSUMPTIONS = [
    'Joint UTC-day blocks are independent; dependence within a day and across assets is unrestricted.',
    'Conditional on observed day weights and a prospectively fixed comparison count.',
    'Unit returns lie in [-1,1]; payouts must be known, available and at most 100 percent.',
    'No additional execution costs. Fixed-stake forecast scenario, not broker profit.',
    'A diagnostic pass is not random-time superiority or permission for real trading.',
]
VERDICTS = {
    'NO_START': 'Не вычисляется: не задана дата старта (--start-date).',
    'WITHHELD': 'Вердикт удержан: обязательные данные или проверки неполны; положительный вывод недопустим.',
    'COLLECTING': 'Сбор продолжается: решение по плану принимать рано.',
    'REJECT': 'Отклонить: проверенная средняя доходность условной ставки неположительна.',
    'INCONCLUSIVE': 'Неубедительно: положительная EV не подтверждена дневной границей или устойчивостью недель.',
    'NOT_REJECTED': 'Не отвергнуто по автоматическим диагностическим условиям. Это не разрешение реальной торговли; '
                    'случайный временной базис и согласие пар требуют отдельной проверки.',
}


def _pct(value, digits=2):
    return 'н/д' if value is None else ('%.' + str(digits) + 'f%%') % (value * 100)


def parse_start(text, utc_offset):
    """Local midnight of ``YYYY-MM-DD`` as a UTC timestamp."""
    try:
        day = datetime.strptime(text, '%Y-%m-%d').replace(tzinfo=timezone(timedelta(hours=utc_offset)))
    except ValueError:
        raise ValueError('Start date looks like 2026-12-14') from None
    return day.timestamp()


@contextmanager
def _read_budget(db, seconds, max_vm_steps):
    """One shared budget for replay, payout history and sensitivity; no writes."""
    deadline, used = time.monotonic() + seconds, 0

    def check():
        if time.monotonic() > deadline:
            raise sqlite3.OperationalError('WEEKLY_QUERY_TIME_BUDGET')

    def progress():
        nonlocal used
        used += 1000
        return int(used > max_vm_steps or time.monotonic() > deadline)

    db.set_progress_handler(progress, 1000)
    try:
        yield check
    finally:
        db.set_progress_handler(None, 0)


def _protocol(db, now):
    row = db.execute('SELECT registered_at,parameters_hash,validation_start,min_samples '
                     'FROM model_protocols WHERE model=? AND version=?', (MODEL, MODEL_VERSION)).fetchone()
    if row is None:
        return None, 'PROTOCOL_NOT_REGISTERED'
    registered, parameters_hash, start, minimum = row
    protocol = dict(model=MODEL, model_version=MODEL_VERSION, registered_at=registered,
                    parameters_hash=parameters_hash, validation_start=start, min_samples=minimum)
    if parameters_hash != PARAMETERS_HASH:
        return protocol, 'PROTOCOL_PARAMETERS_MISMATCH'
    if (number(registered) is None or number(start) is None or not 0 <= registered <= start <= now
            or type(minimum) is not int or minimum < 100):
        return protocol, 'INVALID_OR_FUTURE_PROTOCOL'
    return protocol, None


def _identity(row):
    return tuple(row.get(name) for name in (
        'asset', 'model', 'model_version', 'created', 'due', 'entry_ts', 'entry', 'direction'))


def _verified_tie(row):
    """Replay excludes ties after full formation gates but before saved integrity."""
    ev = row.get('evidence', {})
    price = ev.get('settlement_price')
    return (row.get('reason') == 'TIE_EXCLUDED' and row.get('outcome') == 'TIE'
            and ev.get('reconstructed_outcome') == 'TIE' and number(price) is not None
            and ('exit' not in row or (number(row['exit']) is not None
                 and math.isclose(row['exit'], price, rel_tol=1e-10, abs_tol=1e-12))))


def _cohort(replay, start, now, events, check):
    """Deduplicate registered forecasts, preserving every mature exclusion."""
    groups, excluded = defaultdict(list), Counter()
    ignored, pending = Counter(), 0
    for row in replay['records'] + replay['rejections']:
        check()
        if row.get('model') != MODEL or row.get('model_version') != MODEL_VERSION:
            ignored['other_model_or_version'] += 1
            continue
        created, due = number(row.get('created')), number(row.get('due'))
        if created is None or not start <= created <= now:
            ignored['outside_registered_window'] += 1
            continue
        # A valid horizon whose settlement window is open is pending, not missing.
        if due is not None and abs(due - created - 60) <= 1e-6 and due + 5 > now:
            pending += 1
            continue
        groups[_identity(row)].append(row)
    records, decisive = [], []
    duplicates = sum(len(rows) - 1 for rows in groups.values())
    price_unknown = unavailable = 0
    for copies in groups.values():
        check()
        states = {(r.get('status'), r.get('outcome'), r.get('exit')) for r in copies}
        if len(states) != 1:
            excluded['DUPLICATE_STORED_STATE_CONFLICT'] += 1
            continue
        row = copies[0]
        if not all('reason' not in r or _verified_tie(r) for r in copies):
            excluded[row.get('reason', 'DUPLICATE_UNVERIFIED_COPY')] += 1
            continue
        outcome = row.get('verified_outcome') if 'reason' not in row else 'TIE'
        if outcome not in ('WIN', 'LOSS', 'TIE'):
            excluded['VERIFIED_OUTCOME_UNAVAILABLE'] += 1
            continue
        found = payout_at(events, row['asset'], row['created'])
        if found is None:
            price_unknown += 1
            excluded['PAYOUT_UNKNOWN'] += 1
            continue
        payout, available = found
        if not available:
            unavailable += 1
            excluded['ASSET_UNAVAILABLE_AT_SIGNAL'] += 1
            continue
        item = dict(row, verified_outcome=outcome, payout_percent=payout,
                    unit_return=payout / 100 if outcome == 'WIN' else -1.0 if outcome == 'LOSS' else 0.0)
        records.append(item)
        if outcome != 'TIE':
            decisive.append(row)
    expected = len(groups)
    coverage = dict(expected_matured=expected, verified_with_known_payout=len(records),
                    independent_verified_before_payout=len(records) + price_unknown + unavailable,
                    not_yet_due_occurrences=pending, duplicate_occurrences=duplicates,
                    excluded=dict(sorted(excluded.items())), ignored=dict(ignored),
                    payout_unknown=price_unknown, asset_unavailable_at_signal=unavailable,
                    verified_coverage=len(records) / expected if expected else None,
                    complete=bool(expected) and not excluded and not replay.get('truncated'))
    return records, decisive, coverage


def sample(records, since, until, tests, asset=None):
    """Pure summary of already fully verified, payout-supported unit returns."""
    if (type(tests) is not int or tests < 1 or number(since) is None or number(until) is None
            or since > until):
        raise ValueError('Valid ordered sample times and a positive comparison count required')
    rows = [r for r in records if since <= r['created'] <= until and (asset is None or r['asset'] == asset)]
    if any(number(r.get('unit_return')) is None or not -1 <= r['unit_return'] <= 1 for r in rows):
        raise ValueError('Finite unit returns in [-1,1] required')
    n = len(rows)
    days = defaultdict(list)
    for row in rows:
        days[int(row['created'] // DAY)].append(row['unit_return'])
    mean = sum(r['unit_return'] for r in rows) / n if n else None
    weight_squares = sum((len(values) / n) ** 2 for values in days.values()) if n else None
    margin = math.sqrt(2 * weight_squares * math.log(tests / ALPHA)) if n else None
    lower = max(-1.0, mean - margin) if n else None
    wins = sum(r['verified_outcome'] == 'WIN' for r in rows)
    losses = sum(r['verified_outcome'] == 'LOSS' for r in rows)
    ties = n - wins - losses
    return dict(with_known_payout=n, n=n, wins=wins, losses=losses, ties=ties,
                win_rate=wins / (wins + losses) if wins + losses else None,
                win_rate_denominator='verified_WIN_LOSS_only',
                mean_payout_percent=sum(r['payout_percent'] for r in rows) / n if n else None,
                mean_required_win_rate=sum(1 / (1 + r['payout_percent'] / 100) for r in rows) / n if n else None,
                aggregate_threshold_scope='descriptive_only_not_variable_payout_EV_test',
                realized_return_per_stake=mean, unit_ev=mean, ev_lower_adj=lower,
                ev_upper_adj=min(1.0, mean + margin) if n else None,
                ev_margin=margin, day_blocks=len(days), day_weight_squares=weight_squares,
                day_blocks_detail=[dict(utc_day=day, n=len(values), unit_ev=sum(values) / len(values))
                                   for day, values in sorted(days.items())],
                block_method=BOUND_METHOD, alpha=ALPHA, tests=tests, min_day_blocks=MIN_BLOCKS,
                clears_adj=bool(n and len(days) >= MIN_BLOCKS and mean > 0 and lower > 0),
                payout_unknown=0, wilson_lower_adj=None, win_rate_minus_required=None,
                executed_trade_profit=False, return_basis='FULL_REPLAY_REGISTERED_FIXED_STAKE_SCENARIO')


def weeks(records, start, now, tests):
    result, index = [], 0
    while start + index * WEEK < now:
        begin, end = start + index * WEEK, start + (index + 1) * WEEK
        complete = end <= now
        row = sample(records, begin, math.nextafter(min(end, now), -math.inf) if complete else now, tests)
        result.append(dict(index=index + 1, since=begin, until=min(end, now), complete=complete,
                           n=row['n'], win_rate=row['win_rate'], unit_ev=row['unit_ev'],
                           positive=None if not row['n'] else row['unit_ev'] > 0))
        index += 1
    return result


def assets(records, start, now, tests):
    return [dict(sample(records, start, now, tests, name), asset=name)
            for name in sorted({r['asset'] for r in records})]


def verdict(total, week_rows, start, now, target=TARGET_SAMPLES, min_days=MIN_DAYS, reasons=()):
    if start is None:
        return 'NO_START'
    if reasons:
        return 'WITHHELD'
    if (not isinstance(total, dict) or number(total.get('unit_ev')) is None
            or type(total.get('n')) is not int or type(total.get('day_blocks')) is not int):
        return 'WITHHELD'
    if total['unit_ev'] <= 0:
        return 'REJECT'
    if total['n'] < target or now - start < min_days * DAY or total['day_blocks'] < MIN_BLOCKS:
        return 'COLLECTING'
    complete = [week for week in week_rows if week['complete']]
    if not complete or any(not week['n'] for week in complete):
        return 'WITHHELD'
    if (total.get('clears_adj') is not True or number(total.get('ev_lower_adj')) is None
            or total['ev_lower_adj'] <= 0
            or sum(week['positive'] is True for week in complete) / len(complete) < POSITIVE_WEEKS):
        return 'INCONCLUSIVE'
    return 'NOT_REJECTED'


def _sensitivity(db, now, start, max_predictions, check):
    try:
        return sensitivity.analyze(db, now, now - start, max_predictions=max_predictions, budget_check=check)
    except (sqlite3.Error, ValueError) as error:
        return dict(state='unavailable', detail=str(error))


def _sensitivity_reasons(result, decisive, now):
    if result.get('state') != 'ready':
        return ['SENSITIVITY_UNAVAILABLE']
    problems = []
    if result.get('as_of', result.get('evaluated_at')) != now:
        problems.append('SENSITIVITY_ASOF_MISMATCH')
    fingerprint = getattr(sensitivity, 'reference_fingerprint', None)
    if (fingerprint is None or result.get('reference_identity_sha256') != fingerprint(decisive)
            or result.get('reference_count') != len(decisive)):
        problems.append('SENSITIVITY_COHORT_MISMATCH')
    if not result.get('baseline_integrity_ok'):
        problems.append('SENSITIVITY_BASELINE_INTEGRITY')
    if not result.get('full_reference_support'):
        problems.append('SENSITIVITY_INCOMPLETE_SUPPORT')
    if not result.get('full_payout_support'):
        problems.append('SENSITIVITY_PAYOUT_SUPPORT')
    return problems


def _budget(db, now, utc_offset):
    try:
        return budget.analyze(db, now, utc_offset=utc_offset)
    except (sqlite3.Error, ValueError) as error:
        return dict(state='unavailable', detail=str(error))


def build(db, now, start=None, window_days=7, tests=1, utc_offset=budget.DEFAULT_UTC_OFFSET, *,
          offline_snapshot=False, max_predictions=MAX_PREDICTIONS, query_seconds=15, max_vm_steps=20000000):
    """Read an acknowledged offline snapshot under a shared query budget.

    Callers own the connection/transaction. CLI uses mode=ro and a stable read
    transaction. A default call never scans predictions, quotes or payout data.
    """
    if type(tests) is not int or tests < 1:
        raise ValueError('The number of comparisons must be a positive integer')
    if type(offline_snapshot) is not bool:
        raise ValueError('offline_snapshot must be an explicit boolean acknowledgement')
    if number(utc_offset) is None or not -12 <= utc_offset <= 14:
        raise ValueError('UTC offset must be finite and between -12 and 14 hours')
    if (number(window_days) is None or window_days <= 0 or number(now) is None
            or (start is not None and (number(start) is None or start > now))):
        raise ValueError('A finite time and a positive ordered window are required')
    if type(max_predictions) is not int or not 1 <= max_predictions <= MAX_PREDICTIONS_CAP:
        raise ValueError('max_predictions must be 1..50000')
    if number(query_seconds) is None or not 0 < query_seconds <= 120:
        raise ValueError('query_seconds must be finite and in (0,120]')
    if type(max_vm_steps) is not int or not 1 <= max_vm_steps <= 200000000:
        raise ValueError('max_vm_steps must be 1..200000000')
    report = dict(state='withheld', model=MODEL, model_version=MODEL_VERSION, parameters_hash=PARAMETERS_HASH,
                  replay_rule_version=REPLAY_RULE_VERSION, as_of=now, requested_start=start, start=None,
                  tests=tests, executed_trade_profit=False, real_trading_authorized=False,
                  window_days=window_days, window=sample([], now - window_days * DAY, now, tests),
                  target_samples=TARGET_SAMPLES, min_days=MIN_DAYS, min_day_blocks=MIN_BLOCKS,
                  bound_method=BOUND_METHOD, assumptions=ASSUMPTIONS, reasons=[],
                  snapshot_acknowledged=bool(offline_snapshot), max_predictions=max_predictions,
                  query_seconds=query_seconds, max_vm_steps=max_vm_steps,
                  sensitivity=dict(state='unavailable', detail='not evaluated'),
                  budget=dict(state='unavailable', detail='not evaluated'),
                  mandatory_checks=['registered_protocol', 'full_replay_complete_coverage', 'known_available_payout',
                                    'full_cohort_sensitivity_support_and_integrity'],
                  manual_checks_required=['independent_random_time_baseline', 'cross_asset_consistency'])
    if not offline_snapshot:
        report['reasons'].append('OFFLINE_SNAPSHOT_REQUIRED')
    else:
        try:
            with _read_budget(db, query_seconds, max_vm_steps) as check:
                protocol, issue = _protocol(db, now)
                report['protocol'] = protocol
                if issue:
                    report['reasons'].append(issue)
                else:
                    cohort_start = protocol['validation_start']
                    report.update(start=cohort_start, elapsed_days=(now - cohort_start) / DAY)
                    if start is not None and start > cohort_start:
                        report['reasons'].append('REQUESTED_START_TRUNCATES_REGISTERED_COHORT')
                    if now == cohort_start:
                        report['reasons'].append('NO_POSTREGISTRATION_FOLLOWUP')
                    else:
                        replay = replay_predictions(db, now, window_seconds=now - cohort_start,
                                                    max_predictions=max_predictions, include_evidence=True)
                        report['replay'] = {key: replay.get(key) for key in (
                            'replay_rule_version', 'examined', 'total_in_window', 'truncated', 'excluded')}
                        if replay.get('truncated'):
                            report['reasons'].append('PREDICTION_LIMIT_TRUNCATED')
                        if replay.get('excluded', {}).get('SOURCE_SCHEMA_UNSUPPORTED'):
                            report['reasons'].append('REPLAY_SCHEMA_UNSUPPORTED')
                        records, decisive, coverage = _cohort(replay, cohort_start, now, load_events(db), check)
                        report['coverage'] = coverage
                        if not coverage['complete']:
                            report['reasons'].append('INCOMPLETE_REGISTERED_MATURED_COVERAGE')
                        total = sample(records, cohort_start, now, tests)
                        total.update(payout_unknown=coverage['payout_unknown'],
                                     asset_unavailable_at_signal=coverage['asset_unavailable_at_signal'])
                        report.update(total=total, weeks=weeks(records, cohort_start, now, tests),
                                      assets=assets(records, cohort_start, now, tests),
                                      window=sample(records, now - window_days * DAY, now, tests))
                        if any(w['complete'] and not w['n'] for w in report['weeks']):
                            report['reasons'].append('EMPTY_COMPLETE_WEEK')
                        if decisive:
                            sens = _sensitivity(db, now, cohort_start, max_predictions, check)
                            report['sensitivity'] = sens
                            report['reasons'].extend(_sensitivity_reasons(sens, decisive, now))
                        else:
                            report['reasons'].append('SENSITIVITY_NO_DECISIVE_REFERENCE')
                        check()
                        report['budget'] = _budget(db, now, utc_offset)
        except (sqlite3.Error, ValueError) as error:
            report['reasons'].append('SOURCE_READ_UNAVAILABLE_OR_BUDGET_EXCEEDED')
            report['read_error'] = str(error)
    report['reasons'] = sorted(set(report['reasons']))
    if start is None:
        report['verdict'] = 'NO_START'
    elif 'total' not in report:
        report['verdict'] = 'WITHHELD'
    else:
        report['verdict'] = verdict(report['total'], report['weeks'], report['start'], now,
                                    reasons=report['reasons'])
    report['state'] = 'withheld' if report['reasons'] else 'ready'
    report['verdict_text'] = VERDICTS[report['verdict']]
    return report


def _stamp(value, utc_offset):
    return datetime.fromtimestamp(value, timezone(timedelta(hours=utc_offset))).strftime('%Y-%m-%d %H:%M')


def _sample_line(row):
    return ('проверено %d (WIN %d / LOSS %d / TIE %d), EV условной ставки %s, нижняя дневная граница %s; блоков %d'
            % (row['n'], row['wins'], row['losses'], row['ties'], _pct(row['unit_ev']),
               _pct(row['ev_lower_adj']), row['day_blocks']))


def render(report, utc_offset=budget.DEFAULT_UTC_OFFSET):
    lines = ['# Недельный отчёт проверки', '',
             'Модель `%s`, версия `%s`, на момент %s (UTC%+g). Сравнений: %d.' % (
                 report['model'], report['model_version'], _stamp(report['as_of'], utc_offset),
                 utc_offset, report['tests']),
             'Условная ставка: WIN = выплата/100, LOSS = −1, TIE = 0. Дополнительные издержки = 0.',
             'Только зарегистрированная когорта с независимым полным replay. Это не прибыль сделок на счёте.', '',
             '## Решение по плану', '', '**%s**' % report['verdict_text'], '']
    if report['reasons']:
        lines += ['Причины удержания: ' + ', '.join('`%s`' % x for x in report['reasons']), '']
    if report.get('total'):
        total, coverage = report['total'], report['coverage']
        lines += ['## Накопленная выборка', '',
                  'С регистрации: %.1f дней; нужно %d дней, %d прогнозов и %d непустых дневных блоков.' % (
                      report['elapsed_days'], report['min_days'], report['target_samples'], report['min_day_blocks']),
                  _sample_line(total),
                  'Полностью проверено с известной доступной выплатой: %d из %d созревших; ожидают срока: %d.' % (
                      coverage['verified_with_known_payout'], coverage['expected_matured'],
                      coverage['not_yet_due_occurrences']),
                  'Исключения: ' + json.dumps(coverage['excluded'], ensure_ascii=False), '',
                  '## Недели', '', '| Неделя | Период | Прогнозов | EV ставки | Положительная |',
                  '|---|---|---|---|---|']
        for week in report['weeks']:
            lines.append('| %d%s | %s — %s | %d | %s | %s |' % (
                week['index'], '' if week['complete'] else ' (не завершена)',
                _stamp(week['since'], utc_offset)[:10], _stamp(week['until'], utc_offset)[:10], week['n'],
                _pct(week['unit_ev']), {True: 'да', False: 'нет', None: 'нет данных'}[week['positive']]))
        complete = [w for w in report['weeks'] if w['complete']]
        lines += ['', 'Положительных завершённых недель: %d из %d. Пустая полная неделя удерживает вердикт.' % (
            sum(w['positive'] is True for w in complete), len(complete)), '',
            '## По активам', '', '| Актив | Прогнозов | EV ставки | Дневная граница EV |', '|---|---|---|---|']
        for row in report['assets']:
            lines.append('| %s | %d | %s | %s |' % (
                row['asset'], row['n'], _pct(row['unit_ev']), _pct(row['ev_lower_adj'])))
        lines += ['']
    lines += ['## Последние %g дн.' % report['window_days'], '', _sample_line(report['window']), '',
              '## Граница EV', '', '`%s`.' % report['bound_method'],
              'margin = sqrt(2 × sum((n_day/N)^2) × log(tests/0.05)); lower = max(−1, mean_return − margin).',
              'Предположение: независимость совместных UTC-дней; внутри дня и между парами независимость не требуется.',
              'Вес дня фиксируется наблюдённым числом прогнозов. Это условная консервативная диагностика, '
              'не точная вероятность следующей победы. Число сравнений задаётся до просмотра результатов.', '',
              '## Чувствительность', '']
    sens = report['sensitivity']
    if sens.get('state') != 'ready':
        lines += ['Недоступно: %s' % sens.get('detail', sens.get('reason', 'нет данных')), '']
    else:
        lines += ['Полная поддержка исходной когорты: %s; целостность базовой пары: %s.' % (
            sens.get('full_reference_support'), sens.get('baseline_integrity_ok')),
            'Диагностика переменной выплаты не подменяет EV сравнением доли побед со средней безубыточностью.', '']
    lines += ['## Бюджет потерь', '']
    spend = report['budget']
    lines += [budget.render_table(spend) if spend.get('state') == 'ready'
              else 'Недоступно: %s' % spend.get('detail', 'нет данных'), '']
    lines += ['---', 'Не проверялось автоматически: независимый случайный временной базис '
              '(`signaldesk.random_time_baseline`) и согласие результатов между парами. '
              'Ни один вердикт не разрешает реальную торговлю и не меняет DecisionGate или замороженную модель.']
    return '\n'.join(lines) + '\n'


def main(argv=None):
    parser = argparse.ArgumentParser(description='Недельная EV-диагностика (ограниченное чтение offline snapshot).')
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--folder', type=Path, help='папка снимка с analysis.sqlite3')
    source.add_argument('--database', type=Path, help='явный путь отдельного SQLite snapshot')
    parser.add_argument('--offline-snapshot', action='store_true', help='подтвердить отдельный offline snapshot, не live DB')
    parser.add_argument('--start-date', help='дата старта, ГГГГ-ММ-ДД; не обрезает зарегистрированную когорту')
    parser.add_argument('--tests', type=int, default=1, help='заранее заданное число всех сравнивавшихся гипотез')
    parser.add_argument('--window-days', type=float, default=7)
    parser.add_argument('--utc-offset', type=float, default=budget.DEFAULT_UTC_OFFSET)
    parser.add_argument('--now', type=float, help='момент расчёта (UTC timestamp), по умолчанию сейчас')
    parser.add_argument('--max-predictions', type=int, default=MAX_PREDICTIONS)
    parser.add_argument('--query-seconds', type=float, default=15)
    parser.add_argument('--max-vm-steps', type=int, default=20000000)
    parser.add_argument('--out', help='сохранить в папку снимка под этим именем (*.md)')
    parser.add_argument('--json', action='store_true', help='вывести JSON вместо Markdown')
    args = parser.parse_args(argv)
    database = args.database.resolve() if args.database else args.folder.resolve() / 'analysis.sqlite3'
    if not database.is_file():
        print('analysis.sqlite3 / snapshot database not found', file=sys.stderr)
        return 2
    target = None
    if args.out:
        name = Path(args.out)
        if name.name != args.out or name.suffix.lower() != '.md' or name.name in ('report.md', '.md'):
            print('--out: нужно имя файла .md без пути, не report.md', file=sys.stderr)
            return 2
        target = database.parent / name
        try:
            if target.resolve() == database or (target.exists() and target.samefile(database)):
                print('--out: отчёт не может заменять исходную базу', file=sys.stderr)
                return 2
        except OSError as error:
            print('--out: не удалось проверить путь: ' + str(error), file=sys.stderr)
            return 2
    try:
        now = time.time() if args.now is None else args.now
        start = parse_start(args.start_date, args.utc_offset) if args.start_date else None
        with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            report = build(db, now, start, args.window_days, args.tests, args.utc_offset,
                           offline_snapshot=args.offline_snapshot, max_predictions=args.max_predictions,
                           query_seconds=args.query_seconds, max_vm_steps=args.max_vm_steps)
        text = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + '\n' if args.json \
            else render(report, args.utc_offset)
        if target is not None:
            _atomic_write(target, text)
    except (sqlite3.Error, OSError, ValueError) as error:
        print(json.dumps(dict(state='unavailable', error_code='WEEKLY_REPORT_UNAVAILABLE', detail=str(error)),
                         ensure_ascii=False))
        return 2
    sys.stdout.write(text)
    return 0


if __name__ == '__main__':
    sys.exit(main())
